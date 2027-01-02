#!/usr/bin/env python3
"""The dependency graph of the repository: a change gives the test targets that it can turn red.

    python3 -I scripts/repository_graph.py --base <ref> [--head <ref>] [--release] [--json]
    python3 -I scripts/repository_graph.py --base <ref> --jobs | --jobs-of-a-push-after <commit> | --every-job

The graph is made new for each change, from the tree of the base and the tree of the head, and no list of files is kept:
- a package owns what is below its folder, and a part of scripts/repository_graph.toml what its patterns match;
- the packages, the edges between them and their test programs come from `cargo metadata` in each of the two trees, the files of
  `include_str!` and the modules behind `#[cfg(test)]` from the sources;
- an added file selects by its owner in the head, a removed one by its owner in the base, a changed one by both. A renamed file is
  a removed and an added one.
A file that no rule owns starts every target, and `faults` names the rule to add. `faults` also names each rule that matches no file
any more. .github/scripts/test_repository_graph.py is red while there is one.
`--jobs` prints two lines for $GITHUB_OUTPUT: `targets=<JSON list>` with the chosen targets, and `jobs=,<job>,<job>,` with the jobs of WORKFLOWS_OF_THE_JOBS that a pull request needs, and says
why on the standard error. `--every-job` prints the lines with each of them.
`--jobs-of-a-push-after` does the same for a push, from the commit that the branch had before it. Without a usable one it prints each job.
Exit codes: 0 the targets are printed, 2 git finds no merge base, or the declared file is refused.
"""
from __future__ import annotations

import argparse
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from collections.abc import Collection, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from functools import cached_property
from pathlib import Path
from typing import Any, Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[1]
DECLARED: Final[Path] = Path(__file__).with_suffix('.toml')
# Each stands for every file of a set of packages, their tests too: those below core/, and all of the workspace. A new package is in
# them with no edit.
CORE: Final[str] = '@core'
WORKSPACE: Final[str] = '@workspace'
# What a graph needs of a tree: a pathspec of git, and the files that it matches.
READ_FROM_A_TREE: Final[Mapping[str, re.Pattern[str]]] = {
    ':(glob)**/*.rs': re.compile(r'.*\.rs'), ':(glob)**/Cargo.toml': re.compile(r'(?:.*/)?Cargo\.toml'), 'Cargo.lock': re.compile(r'Cargo\.lock'),
    ':(glob)**/*.md': re.compile(r'.*\.md'), ':(glob)**/*.mdx': re.compile(r'.*\.mdx'), 'rust-toolchain.toml': re.compile(r'rust-toolchain\.toml'), '.cargo': re.compile(r'\.cargo/.*'), 'scripts/repository_graph.toml': re.compile(r'scripts/repository_graph\.toml'),
}
# The files that decide what the evidence of a release is: the rule of .github/scripts/evidence_still_holds.py with this graph, the run
# that makes the evidence, its servers and tools, and the program that judges it. No part with `read_by_no_proof` may own one of them.
MAKES_THE_EVIDENCE: Final[tuple[str, ...]] = (
    '.github/scripts/evidence_still_holds.py', 'scripts/repository_graph.py', 'scripts/repository_graph.toml', '.github/workflows/evidence.yml',
    '.github/scripts/evidence_plan.py', '.github/workflows/group-verify.yml', '.github/scripts/prepare-test-server.sh', '.github/scripts/add-swap.sh',
    'faults/', 'spec/model/', '.gitattributes',
)
WORKFLOWS_OF_THE_JOBS: Final[tuple[str, ...]] = ('.github/workflows/tests.yml', '.github/workflows/deploy-docs.yml')
FENCE: Final[re.Pattern[str]] = re.compile(r'^\s*(?:`{3,}|~{3,})', re.MULTILINE)
JOB: Final[re.Pattern[str]] = re.compile(r'(?ms)^  (?P<name>[a-z][a-z0-9-]*):\n(?P<text>.*?)(?=^  [a-z][a-z0-9-]*:\n|\Z)')
MODULE: Final[re.Pattern[str]] = re.compile(r'(?:\bpub(?:\([^)]*\))?\s+)?\bmod\s+(?P<name>\w+)\s*;')
# The attributes that end where a module begins. The search starts at the module and goes back, so a file costs one pass.
ATTRIBUTES_BEFORE: Final[re.Pattern[str]] = re.compile(r'(?:#\[[^\]]*\]\s*)+\Z')
PATH_OF_A_MODULE: Final[re.Pattern[str]] = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')
INCLUDED: Final[re.Pattern[str]] = re.compile(r'\binclude(?:_str|_bytes)?!\s*\(\s*(?:"([^"]+)"|concat!\(\s*env!\("CARGO_MANIFEST_DIR"\),\s*"/?([^"]+)"\s*,?\s*\))')


@dataclass(frozen=True, slots=True)
class Package:
    name: str
    folder: str
    # The packages that its production code uses, and those that only its tests use.
    uses: frozenset[str]
    tests_use: frozenset[str]


class Run(Enum):
    LANDING = 'a landing'
    RELEASE = 'the release run'


@dataclass(frozen=True, slots=True)
class Selection:
    # Each chosen target with the first changed path that starts it.
    targets: Mapping[str, str]
    # The changed files that start every target: no part owns them, or they reach no target and their part gives no reason.
    start_everything: tuple[str, ...]


def command_of(target: Mapping[str, Any], declared: Mapping[str, Any]) -> tuple[str, ...]:
    """The words of the command of a guard, with `@pytest` and `@text_pytest` spelled out."""
    spelled: Mapping[str, list[str]] = {'@pytest': declared['pytest'], '@text_pytest': declared.get('text_pytest', [])}
    return tuple(word for part in target['command'] for word in spelled.get(part, (part,)))


def covers(pattern: str, path: str) -> bool:
    return path.startswith(pattern.rstrip('*')) if pattern.endswith(('/', '*')) else path == pattern


def packages_of(metadata: Mapping[str, Any], root: Path) -> tuple[Package, ...]:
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
        text = file.read_text(encoding='utf-8')
        for module in MODULE.finditer(text):
            # No module of the repository has attributes longer than this; a longer row would count as production code.
            found = ATTRIBUTES_BEFORE.search(text, max(0, module.start() - 600), module.start())
            attributes = found[0] if found else ''
            behind = is_test or '#[cfg(test)]' in attributes
            named = PATH_OF_A_MODULE.search(attributes)
            places = [file.parent / named[1]] if named else [folder / f'{module["name"]}.rs', folder / module['name'] / 'mod.rs']
            waiting += [(place.resolve(), behind) for place in places if place.is_file()]
    return frozenset(tests - production)


class GraphRefused(Exception):
    """The declared file names a node that does not exist, or a target with no way to reach it."""


class Graph:
    """Who owns a file, what a node uses, and which targets a changed file can turn red."""

    def __init__(self, root: Path, packages: Iterable[Package], declared: Mapping[str, Any]) -> None:
        missing = {'every_package_uses', 'parts', 'packages', 'targets'} - declared.keys()
        if missing:
            raise GraphRefused(f'{DECLARED.name} has no {", ".join(sorted(missing))}: it has another form')
        self.root = root.resolve()
        self.packages = {package.name: package for package in packages}
        self.parts: Mapping[str, Mapping[str, Any]] = declared['parts']
        own = {f'{name}: unit tests': {'runs': [f'{name}:tests']} for name in self.packages}
        self.targets: dict[str, Mapping[str, Any]] = {**own, **declared['targets']}
        self.declared = declared
        self.declared_uses: Mapping[str, Mapping[str, list[str]]] = declared['packages']
        self.every_package_uses: list[str] = declared['every_package_uses']
        self.nodes = frozenset({*self.parts, *self.packages, *(f'{name}:tests' for name in self.packages)})
        self._check_the_names()

    def _check_the_names(self) -> None:
        named = [name for target in self.targets.values() for kind in ('runs', 'reads', 'in_a_landing', 'not_in_a_landing', 'inner_changes_of') for name in target.get(kind, [])]
        named += [name for part in self.parts.values() for name in (*part.get('uses', []), *([part['within']] if 'within' in part else []))] + self.every_package_uses
        named += [name for package in self.declared_uses.values() for names in package.values() for name in names]
        unknown = {name for name in named if name not in self.nodes and name not in (CORE, WORKSPACE)} | (self.declared_uses.keys() - self.packages.keys())
        empty = [name for name, target in self.targets.items() if not target.get('runs') and not target.get('reads') and not target.get('reads_every_file')]
        unexplained = [name for name, target in self.targets.items() if any(key in target for key in ('in_a_landing', 'not_in_a_landing', 'inner_changes_of')) != ('why' in target)]
        if unknown or empty or unexplained:
            raise GraphRefused(f'{DECLARED.name}: unknown names {sorted(unknown)}; targets that nothing reaches {empty}; a rule by hand without why {unexplained}')

    @cached_property
    def read_by_no_proof(self) -> Mapping[str, str]:
        """The parts that no proof of the evidence reads, each with its reason.

        Raises GraphRefused for a mark that cannot be true: the part holds a file that makes the evidence, or a package compiles it."""
        marked = {name: part['read_by_no_proof'] for name, part in self.parts.items() if 'read_by_no_proof' in part}
        refused = [f'{name}: it gives no reason' for name, reason in marked.items() if not isinstance(reason, str) or not reason.strip()]
        for file in MAKES_THE_EVIDENCE:
            inside = {name for pattern, name in self.places if name in marked and file.endswith('/') and pattern.startswith(file)}
            refused += [f'{name}: it holds {file}, which makes the evidence' for name in sorted(inside | ({self.owner_of(file)} & marked.keys()))]
        for package in self.packages:
            for node in (package, f'{package}:tests'):
                refused += [f'{name}: {node} compiles or reads it' for name in sorted(self.with_all_uses([node]) & marked.keys())]
        if refused:
            raise GraphRefused(f'{DECLARED.name}: read_by_no_proof is wrong for ' + '; '.join(refused))
        return marked

    @cached_property
    def places(self) -> list[tuple[str, str]]:
        """Each pattern with its owner, the longest first."""
        declared = [(pattern, name) for name, part in self.parts.items() for pattern in part['files']]
        owned = [(f'{package.folder}/', package.name) for package in self.packages.values()]
        return sorted([*declared, *owned], key=lambda one: -len(one[0].rstrip('*')))

    @cached_property
    def test_files(self) -> frozenset[str]:
        found = (files_of_the_tests(self.root / package.folder / 'src') for package in self.packages.values())
        return frozenset(file.relative_to(self.root).as_posix() for files in found for file in files)

    def owner_of(self, path: str) -> str | None:
        owner = next((name for pattern, name in self.places if covers(pattern, path)), None)
        return f'{owner}:tests' if owner in self.packages and path in self.test_files else owner

    @cached_property
    def included(self) -> dict[str, frozenset[str]]:
        """For each node of a package the owners of the files that its source includes."""
        found: dict[str, set[str]] = {}
        for package in self.packages.values():
            for file in (self.root / package.folder / 'src').rglob('*.rs'):
                for near, from_the_manifest in INCLUDED.findall(file.read_text(encoding='utf-8')):
                    place = (file.parent / near if near else self.root / package.folder / from_the_manifest).resolve()
                    if place.is_relative_to(self.root) and (owner := self.owner_of(place.relative_to(self.root).as_posix())) is not None:
                        holder = self.owner_of(file.relative_to(self.root).as_posix())
                        found.setdefault(holder if holder in self.nodes and holder.partition(':')[0] in self.packages else f'{package.name}:tests', set()).add(owner)
        return {node: frozenset(owners) for node, owners in found.items()}

    def direct_uses(self, node: str) -> frozenset[str]:
        name, _, kind = node.partition(':')
        if name not in self.packages:
            return frozenset(self.parts[node].get('uses', []))
        package, declared = self.packages[name], self.declared_uses.get(name, {})
        if kind == 'tests':
            return frozenset({name, *package.tests_use, *declared.get('tests_use', []), *self.included.get(node, ())})
        return frozenset({*package.uses, *declared.get('uses', []), *self.every_package_uses, *self.included.get(node, ())})

    def with_all_uses(self, nodes: Iterable[str]) -> frozenset[str]:
        """`nodes` and everything that they use, over all steps."""
        found: set[str] = set()
        waiting = list(nodes)
        while waiting:
            if (node := waiting.pop()) not in found:
                found.add(node)
                waiting += self.direct_uses(node)
        return frozenset(found)

    def spelled_out(self, nodes: Iterable[str]) -> frozenset[str]:
        found: set[str] = set()
        for node in nodes:
            match node:
                case '@core':
                    packages = [name for name, package in self.packages.items() if package.folder.split('/')[0] == 'core']
                case '@workspace':
                    packages = list(self.packages)
                case _:
                    found.add(node)
                    continue
            found |= {name + kind for name in packages for kind in ('', ':tests')}
        return frozenset(found | {name for name, part in self.parts.items() if part.get('within') in found})

    def nodes_of(self, target: str, run: Run) -> frozenset[str]:
        """The nodes whose change starts `target`."""
        facts = self.targets[target]
        if run is Run.LANDING and 'in_a_landing' in facts:
            return self.spelled_out(facts['in_a_landing'])
        whole = self.with_all_uses(self.spelled_out(facts.get('runs', []))) | self.spelled_out(facts.get('reads', []))
        return whole - self.spelled_out(facts.get('not_in_a_landing', [])) if run is Run.LANDING else whole

    def targets_of_nodes(self, run: Run) -> dict[str, frozenset[str]]:
        found: dict[str, set[str]] = {}
        for target in self.targets:
            for node in self.nodes_of(target, run):
                found.setdefault(node, set()).add(target)
        for name, part in self.parts.items():
            if 'starts_everything' in part:
                found[name] = set(self.targets)
        return {node: frozenset(targets) for node, targets in found.items()}

    def _is_a_page_without(self, path: str, text: str) -> bool:
        """Whether `path` is a page of this tree in which the pattern `text` does not stand. A page that is not there counts as one that has it,
        and so does one with an open fence, which each program that reads the blocks refuses."""
        file = self.root / path
        if not path.endswith(('.md', '.mdx')) or not file.is_file():
            return False
        page = file.read_text(encoding='utf-8')
        return len(FENCE.findall(page)) % 2 == 0 and re.search(text, page, re.MULTILINE | re.IGNORECASE) is None

    def select(self, changed: Iterable[str], run: Run = Run.LANDING) -> Selection:
        """Each target that a changed path starts, with the first path that does."""
        reached = self.targets_of_nodes(run)
        because: dict[str, str] = {}
        everything: list[str] = []
        paths = list(changed)
        for path in paths:
            owner = self.owner_of(path)
            targets = reached.get(owner, frozenset()) if owner is not None else frozenset()
            if not targets and not (owner in self.parts and 'reaches_no_target' in self.parts[owner]):
                everything.append(path)
            for target in targets:
                only_with = self.targets[target].get('only_with')
                if only_with is None or not self._is_a_page_without(path, only_with):
                    because.setdefault(target, path)
        if run is Run.RELEASE:
            because |= {name: path for name, target in self.targets.items() if target.get('reads_every_file') for path in paths[:1]}
        if everything:
            because = {target: because.get(target, everything[0]) for target in self.targets}
        return Selection({target: because[target] for target in self.targets if target in because}, tuple(everything))

    def faults(self, tracked: Iterable[str], generators: Iterable[str] = ()) -> list[str]:
        """What is wrong between the rules and the files of the tree. Each line names the rule to add or to take away.

        `generators`: the parts of scripts/write_generated_files.sh that do not always run."""
        files = list(tracked)
        reached = self.targets_of_nodes(Run.LANDING)
        found: list[str] = []
        for path in files:
            owner = self.owner_of(path)
            if owner is None:
                found.append(f'{path}: no rule owns it. Add its folder to a part of {DECLARED.name}')
            elif owner not in reached and 'reaches_no_target' not in self.parts.get(owner, {}):
                found.append(f'{path}: {owner} reaches no target. Name it in a target of {DECLARED.name}')
        for name, part in self.parts.items():
            for pattern in part['files']:
                if not any(covers(pattern, path) for path in files):
                    found.append(f'[parts.{name}] {pattern}: no file matches it any more. Take it away')
        declared = {name for name, target in self.targets.items() if target.get('generator')}
        found += [f'{name}: a generator with no target. Add [targets."{name}"] with generator = true' for name in generators if name not in declared]
        return found


def texts_of_the_jobs(root: Path) -> dict[str, str]:
    """The text of each job of WORKFLOWS_OF_THE_JOBS in the tree `root`, by its name."""
    jobs = ((root / workflow).read_text(encoding='utf-8').partition('\njobs:\n')[2] for workflow in WORKFLOWS_OF_THE_JOBS)
    return {job['name']: job['text'] for text in jobs for job in JOB.finditer(text)}


def targets_of_the_job(graph: Graph, job: str) -> frozenset[str]:
    """The targets that a job holds, with `@core` spelled out."""
    core = frozenset(f'{package.name}: unit tests' for package in graph.packages.values() if package.folder.split('/')[0] == 'core')
    return frozenset().union(*(core if name == CORE else {name} for name in graph.declared['jobs'][job].get('targets', [])))


def jobs_that_name(changed: Iterable[str], texts: Mapping[str, str]) -> dict[str, str]:
    """Each job whose text names a changed file, such as a script that a step calls, with the first such file."""
    found: dict[str, str] = {}
    for path in changed:
        named = re.compile(rf'(?<![\w./-])(?:\./)?{re.escape(path)}(?![\w/-])')
        for job, text in texts.items():
            if named.search(text):
                found.setdefault(job, path)
    return found


def jobs_of(graph: Graph, chosen: Iterable[str], changed: Iterable[str], texts: Mapping[str, str]) -> dict[str, str]:
    """The jobs that a pull request starts, each with the reason: a chosen target, a changed file that its text names, or a part that
    starts every job. `chosen` are the targets of the release run for the changed files, and `texts` the one of each job."""
    declared: Mapping[str, Mapping[str, list[str]]] = graph.declared['jobs']
    targets, paths = frozenset(chosen), list(changed)
    because: dict[str, str] = {}
    for path in paths:
        if 'starts_every_job' in graph.parts.get(graph.owner_of(path) or '', {}):
            because.update(dict.fromkeys(declared.keys() - because.keys(), path))
    # A named file comes first: then the job runs all that it holds, and a chosen target of it cannot hide the step that the file is for.
    for job, path in jobs_that_name(paths, texts).items():
        if job in declared:
            because.setdefault(job, path)
    for job in declared:
        if found := sorted(targets_of_the_job(graph, job) & targets):
            because.setdefault(job, found[0])
    for job, facts in declared.items():
        if user := next((one for one in facts.get('builds_for', []) if one in because), None):
            because.setdefault(job, user)
    return {job: because[job] for job in declared if job in because}


def targets_for_the_steps(graph: Graph, chosen: Iterable[str], jobs: Mapping[str, str], changed: Collection[str]) -> set[str]:
    """The targets whose steps run: the chosen ones, and all of a job that starts for a changed file and not for a target."""
    return set(chosen).union(*(targets_of_the_job(graph, job) for job, reason in jobs.items() if reason in changed))


def line_of_the_targets(targets: Iterable[str]) -> str:
    """The output for the condition of a step: `contains(fromJSON(needs.scope.outputs.targets), 'Python unit tests')`."""
    return f'targets={json.dumps(list(targets))}'


def line_of_the_jobs(jobs: Iterable[str]) -> str:
    """The output for a condition such as `contains(needs.scope.outputs.jobs, ',rust,')`: a comma stands on both sides of each name."""
    return f'jobs=,{",".join(jobs)},'


def read_graph(root: Path) -> Graph:
    """The graph of the tree in the folder `root`.

    Raises GraphRefused when cargo cannot read its packages, or when the declared file does not fit them."""
    listed = subprocess.run(['cargo', 'metadata', '--offline', '--no-deps', '--format-version', '1'], cwd=root, capture_output=True, text=True, check=False)
    if listed.returncode != 0:
        raise GraphRefused(f'cargo metadata in {root}: {listed.stderr.strip()[-400:]}')
    declared = root / 'scripts' / DECLARED.name
    if not declared.is_file():
        raise GraphRefused(f'{root} has no scripts/{DECLARED.name}')
    return Graph(root, packages_of(json.loads(listed.stdout), root), tomllib.loads(declared.read_text(encoding='utf-8')))


def git(repository: Path, *arguments: str) -> str:
    return subprocess.run(['git', *arguments], cwd=repository, capture_output=True, text=True, check=True).stdout


def is_below(repository: Path, commit: str, head: str) -> bool:
    """Whether `commit` is a commit in the history of `head`, and another one. The event of a new branch gives forty zeros, and a forced push a commit
    that is in no history here."""
    if not re.fullmatch(r'[0-9a-f]{40}', commit) or git(repository, 'rev-parse', head).strip() == commit:
        return False
    return subprocess.run(['git', 'merge-base', '--is-ancestor', commit, head], cwd=repository, capture_output=True, check=False).returncode == 0


@contextmanager
def tree_of(repository: Path, commit: str) -> Iterator[Path]:
    """A folder with the files of `commit` that a graph reads. It goes away at the end."""
    kept = git(repository, 'ls-tree', '-r', '--name-only', commit).splitlines()
    # `git archive` fails for a pathspec that matches no file.
    wanted = [pathspec for pathspec, files in READ_FROM_A_TREE.items() if any(map(files.fullmatch, kept))]
    with tempfile.TemporaryDirectory() as folder:
        if wanted:
            packed = subprocess.run(['git', 'archive', commit, '--', *wanted], cwd=repository, capture_output=True, check=True)
            with tarfile.open(fileobj=io.BytesIO(packed.stdout)) as archive:
                archive.extractall(folder, filter='data')
        yield Path(folder)


def select_change(repository: Path, base: str, head: str = 'HEAD', run: Run = Run.LANDING) -> Selection:
    """The targets of the change from `base` to `head`, from the graphs of both trees.

    Raises GraphRefused when the graph of the head cannot be made. Without a graph of the base each removed path starts everything."""
    status = git(repository, 'diff', '--name-status', '--no-renames', '-z', base, head).split('\0')
    changes = list(zip(status[::2], status[1::2]))
    in_the_head = [path for kind, path in changes if kind != 'D']
    in_the_base = [path for kind, path in changes if kind != 'A']
    with tree_of(repository, head) as tree:
        graph = read_graph(tree)
        after = graph.select(in_the_head, run)
    try:
        with tree_of(repository, base) as tree:
            before = read_graph(tree).select(in_the_base, run) if in_the_base else Selection({}, ())
    except GraphRefused:
        # A base with no graph, or with one that does not fit its packages. The head has the changed files, so only the removed ones are left.
        before = Selection({}, tuple(path for kind, path in changes if kind == 'D'))
    everything = (*after.start_everything, *before.start_everything)
    because = {**before.targets, **after.targets}
    if everything:
        because = {**dict.fromkeys(graph.targets, everything[0]), **because}
    return Selection(because, everything)


def main() -> int:
    parser = argparse.ArgumentParser(description='The test targets that a change can turn red.')
    parser.add_argument('--base')
    parser.add_argument('--head', default='HEAD')
    parser.add_argument('--release', action='store_true', help='without the rules by hand of a landing')
    parser.add_argument('--json', action='store_true', help='print one JSON object for landing-turn: the chosen targets, and the facts of every target')
    parser.add_argument('--jobs', action='store_true', help='print the jobs that a pull request starts')
    parser.add_argument('--every-job', action='store_true', help='print each job that a pull request can start')
    parser.add_argument('--jobs-of-a-push-after', metavar='COMMIT', help='print the jobs of a push; COMMIT is the one that the branch had before')
    given = parser.parse_args()
    if given.jobs_of_a_push_after is not None:
        if is_below(REPOSITORY, given.jobs_of_a_push_after, given.head):
            given.base, given.jobs = given.jobs_of_a_push_after, True
        else:
            print(f'each job, because no commit {given.jobs_of_a_push_after!r} is below {given.head}', file=sys.stderr)
            given.every_job = True
    if given.every_job:
        graph = read_graph(REPOSITORY)
        print(line_of_the_targets(graph.targets))
        print(line_of_the_jobs(graph.declared['jobs']))
        return 0
    if given.base is None:
        parser.error('--base is needed')
    found = subprocess.run(['git', 'merge-base', given.base, given.head], cwd=REPOSITORY, capture_output=True, text=True, check=False)
    if found.returncode != 0:
        print(f'git finds no merge base of {given.base} and {given.head}', file=sys.stderr)
        return 2
    try:
        chosen = select_change(REPOSITORY, found.stdout.strip(), given.head, Run.RELEASE if given.release or given.jobs else Run.LANDING)
    except GraphRefused as refused:
        print(refused, file=sys.stderr)
        return 2
    for path in chosen.start_everything:
        print(f'no rule owns it, so every target: {path}', file=sys.stderr)
    if given.jobs:
        changed = git(REPOSITORY, 'diff', '--name-only', '--no-renames', '-z', found.stdout.strip(), given.head).split('\0')[:-1]
        read = read_graph(REPOSITORY)
        jobs = jobs_of(read, chosen.targets, changed, texts_of_the_jobs(REPOSITORY))
        for job, reason in jobs.items():
            print(f'- {job}: {reason}', file=sys.stderr)
        steps = targets_for_the_steps(read, chosen.targets, jobs, changed)
        print(line_of_the_targets(name for name in read.targets if name in steps))
        print(line_of_the_jobs(jobs))
        return 0
    if given.json:
        # The facts of the declared file here, which is the one of the head: landing-turn runs on a clean head.
        declared = tomllib.loads(DECLARED.read_text(encoding='utf-8'))
        kept = ('check', 'server', 'first_stage', 'generator')
        facts = {name: {key: target[key] for key in kept if key in target} for name, target in declared['targets'].items()}
        for name, target in declared['targets'].items():
            if 'command' in target:
                facts[name]['command'] = command_of(target, declared)
        print(json.dumps({'chosen': dict(chosen.targets), 'start_everything': chosen.start_everything, 'targets': facts}))
        return 0
    for target, path in chosen.targets.items():
        print(f'{target}\t{path}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
