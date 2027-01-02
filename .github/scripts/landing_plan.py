"""Plans a landing run of tests.yml: the checks that the changed paths need, and the tests that the caller names.

    python3 -I .github/scripts/landing_plan.py --base <ref> --tests '<names>'

A name in `--tests` is one of these, with spaces or line ends between them:
- a filter of the core library tests:       workflow_engine::signals::tests
- a filter of the Rust client library:      perennial::compile::tests
- a test file of the Rust client:           clients/rust/perennial/tests/caller_transaction_e2e.rs
  (tests/client_integration.rs stands for the program with all files that have none of their own)
- a pytest file or node id:                 clients/python/tests/unit/test_codec.py::test_round_trip
- a test file of the TypeScript client:     clients/typescript/tests/integration/lost_call_parse.test.ts
- a test file or node id of the CI scripts: .github/scripts/test_run_scopes.py
or the one word `none`, for a change that no test can show, such as a text.

A filter must have a test in the source of its crate that runs. For the core that is one of the crates of
core/tests/fixtures/crates.toml, and the job compiles only the crates that have a named test. A name that the source does not
decide, as of a test that a macro makes, is allowed, and the plan says so: the job itself fails when no test has it.

    python3 -I .github/scripts/landing_plan.py --base <ref> --guards

prints one JSON object for each guard of the changed paths (the targets of scripts/repository_graph.toml with a command), with its name, the first path that asks for it and
its command, and nothing else. A command runs from the root of the repository; it needs a PostgreSQL server where `server` is true.

It prints the plan, and writes it to $GITHUB_OUTPUT. scripts/repository_graph.py says which checks a path
needs; a path that it does not know starts every check.
Exit codes: 0 the plan is written, 2 a name is not one of these or names nothing, the list of the crates is not valid, or git
finds no merge base.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Final

# `python3 -I` leaves the folder of the script out.
sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parents[2] / 'scripts')]

from core_crates import CoreCrate, CrateListRefused, read_core_crates, unit_test_arguments
from repository_graph import Graph, Selection, command_of, line_of_the_jobs, read_graph, select_change
from rust_test_names import Match, read_crate

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
EXIT_REFUSED: Final[int] = 2
# The root file of the crate whose library tests a filter chooses. Those of the core: core_crates.py.
RUST_CLIENT_LIBRARY: Final[str] = 'clients/rust/perennial/src/lib.rs'

# The tests of the CI scripts that guard a file.
PLANNER_TESTS: Final[tuple[str, ...]] = ('.github/scripts/test_landing_plan.py', '.github/scripts/test_run_scopes.py')
SCRIPT_TESTS_OF_PATH: Final[dict[str, tuple[str, ...]]] = {
    '.github/workflows/fault-suite.yml': (
        '.github/scripts/test_group_verify.py', '.github/scripts/test_images.py', '.github/scripts/test_copy_images.py',
        '.github/scripts/test_steps_fail_through_a_pipe.py',
    ),
    '.github/scripts/landing_plan.py': PLANNER_TESTS,
    '.github/scripts/test_landing_plan.py': PLANNER_TESTS,
}
CI_SCRIPT_TEST: Final[re.Pattern[str]] = re.compile(r'(?:\.github/scripts|ci)/test_\w+\.py')

# The jobs of a full run that a landing run starts too, each for a check. Two more run in every landing run.
JOBS_OF_A_CHECK: Final[dict[str, str]] = {'rust': 'rust-lint', 'generated': 'generated-files', 'webui': 'webui'}

# The core tests that compare a generated or recorded file with the code. They run with every change of Rust code.
GUARDS_OF_GENERATED_FILES: Final[tuple[str, ...]] = (
    'client::operation_tests::wire_forms::answer_fixtures::the_',
    'events::tests::the_contract_is_the_snapshot_of_its_version',
    'web::page_contract_tests::',
    'telemetry::catalog::tests::the_catalog_is_its_snapshot',
)


@dataclass(frozen=True, slots=True)
class GuardOfFiles:
    """A test that reads source files or counts names. A change of one of its files can make it red in a landing whose own tests
    are green. Its files: the target with this name in scripts/repository_graph.toml."""

    name: str
    command: tuple[str, ...]
    server: bool


GRAPH: Final[Graph] = read_graph(REPOSITORY)
# The checks of a landing, in the order of their targets in the graph.
CHECKS: Final[tuple[str, ...]] = tuple(target['check'] for target in GRAPH.targets.values() if 'check' in target)
GUARDS_OF_FILES: Final[tuple[GuardOfFiles, ...]] = tuple(
    GuardOfFiles(name, command_of(target, GRAPH.declared), target.get('server', False))
    for name, target in GRAPH.targets.items() if 'command' in target
)


@dataclass(frozen=True, slots=True)
class NamedTests:
    core: tuple[str, ...]
    rust_client_filters: tuple[str, ...]
    rust_client_files: tuple[str, ...]
    python: tuple[str, ...]
    typescript: tuple[str, ...]
    ci_scripts: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NameRefused:
    name: str
    cause: str


@dataclass(frozen=True, slots=True)
class FiltersChecked:
    """Each filter can have a test that runs. For `undecided` the source does not show it."""

    undecided: tuple[str, ...]
    # The root files of the crates that have, or can have, a test of a filter.
    root_files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CoreRun:
    """The library tests of the core that a landing run starts, and the crates that have them."""

    filters: tuple[str, ...]
    crates: tuple[CoreCrate, ...]


def checks_in(chosen: Selection) -> dict[str, str]:
    """Each check of the chosen targets, with the first path that asks for it."""
    every = f'{chosen.start_everything[0]}, which no target of the graph knows' if chosen.start_everything else None
    facts = ((GRAPH.targets.get(name, {}).get('check'), path) for name, path in chosen.targets.items())
    return {check: every or path for check, path in facts if check is not None}


def guards_in(chosen: Selection) -> tuple[tuple[GuardOfFiles, str], ...]:
    """Each guard of the chosen targets, with the first path that asks for it."""
    return tuple((guard, chosen.targets[guard.name]) for guard in GUARDS_OF_FILES if guard.name in chosen.targets)


def checks_of(paths: Sequence[str]) -> dict[str, str]:
    """Each check that a change of the content of `paths` needs."""
    return checks_in(GRAPH.select(paths))


def guards_of(paths: Sequence[str]) -> tuple[tuple[GuardOfFiles, str], ...]:
    """Each guard that a change of the content of `paths` needs."""
    return guards_in(GRAPH.select(paths))


def named_tests(names: Sequence[str], repository: Path) -> NamedTests | NameRefused:
    if not names:
        return NameRefused('', 'a landing run names its tests, or says `none`')
    if tuple(names) == ('none',):
        return NamedTests((), (), (), (), (), ())
    core: list[str] = []
    client_filters: list[str] = []
    client_files: list[str] = []
    python: list[str] = []
    typescript: list[str] = []
    ci_scripts: list[str] = []
    for name in names:
        file = name.partition('::')[0]
        if file.endswith(('.test.ts', '.py', '.rs')):
            if not (repository / file).is_file():
                return NameRefused(name, 'there is no such file; a path begins at the root of the repository')
            if file.startswith('clients/typescript/tests/') and name == file:
                typescript.append(name.removeprefix('clients/typescript/'))
            elif file.startswith('clients/python/tests/') and file.endswith('.py'):
                python.append(name)
            elif CI_SCRIPT_TEST.fullmatch(file):
                ci_scripts.append(name)
            elif re.fullmatch(r'clients/rust/perennial/tests/\w+\.rs', name):
                client_files.append(Path(name).stem)
            elif re.fullmatch(r'core/tests/\w+\.rs', file):
                return NameRefused(name, 'a landing run of Rust code runs each test of core/tests/ that needs no server, and no other one')
            else:
                return NameRefused(name, 'no landing job runs this file')
        elif re.fullmatch(r'perennial::[\w:]+', name):
            client_filters.append(name.removeprefix('perennial::'))
        elif re.fullmatch(r'\w[\w:]*', name) and name != 'none':
            core.append(name)
        else:
            return NameRefused(name, 'it is no test name')
    return NamedTests(tuple(core), tuple(client_filters), tuple(client_files), tuple(python), tuple(typescript), tuple(ci_scripts))


def filters_of(filters: Sequence[str], repository: Path, root_files: Sequence[str]) -> FiltersChecked | NameRefused:
    """Compares name filters with the tests in the source of the crates of `root_files`. Reads no source without a filter."""
    if not filters:
        return FiltersChecked((), ())
    crates = {root_file: read_crate(repository / root_file) for root_file in root_files}
    undecided: list[str] = []
    needed: set[str] = set()
    for name in filters:
        found = {root_file: tests.match(name) for root_file, tests in crates.items()}
        answers = set(found.values())
        if not answers & {Match.RUNS, Match.UNDECIDED}:
            answer = Match.ONLY_IGNORED if Match.ONLY_IGNORED in answers else Match.NO_TEST
            return NameRefused(name, f'{answer.value} in the crate of {" or of ".join(root_files)}')
        if Match.RUNS not in answers:
            undecided.append(name)
        needed.update(root_file for root_file, answer in found.items() if answer in (Match.RUNS, Match.UNDECIDED))
    return FiltersChecked(tuple(undecided), tuple(root_file for root_file in root_files if root_file in needed))


def core_filters_of(checks: dict[str, str], tests: NamedTests) -> tuple[str, ...]:
    """The filters of the core that a run starts: the guards of the generated files with a change of Rust code, and the named ones."""
    return (*(GUARDS_OF_GENERATED_FILES if 'rust' in checks else ()), *tests.core)


def check_filters(
    core_filters: Sequence[str], client_filters: Sequence[str], core_crates: Sequence[CoreCrate], repository: Path
) -> tuple[CoreRun, tuple[str, ...]] | NameRefused:
    """Compares the filters of the core and of the Rust client with their sources. Gives the run of the core, and the filters
    that the source does not decide."""
    core = filters_of(core_filters, repository, [crate.root_file for crate in core_crates])
    if isinstance(core, NameRefused):
        return core
    client = filters_of(client_filters, repository, [RUST_CLIENT_LIBRARY])
    if isinstance(client, NameRefused):
        return NameRefused(f'perennial::{client.name}', client.cause)
    run = CoreRun(tuple(core_filters), tuple(crate for crate in core_crates if crate.root_file in core.root_files))
    return run, (*core.undecided, *(f'perennial::{name}' for name in client.undecided))


def rust_client_programs() -> frozenset[str]:
    """The test programs of the Rust client. Every other file of its tests is a module of the program `client_integration`."""
    manifest = tomllib.loads((REPOSITORY / 'clients/rust/perennial/Cargo.toml').read_text(encoding='utf-8'))
    return frozenset(program['name'] for program in manifest['test'])


def with_the_guards_of(paths: Sequence[str], tests: NamedTests) -> NamedTests:
    """`tests` with the tests of the CI scripts that guard the changed `paths`, each once."""
    guards = (test for path in paths for test in SCRIPT_TESTS_OF_PATH.get(path, ()))
    return replace(tests, ci_scripts=tuple(dict.fromkeys((*tests.ci_scripts, *guards))))


def outputs_of(checks: dict[str, str], tests: NamedTests, core: CoreRun) -> dict[str, str]:
    """The lines for $GITHUB_OUTPUT. The names hold no space, so a space stands between two of them."""
    programs = rust_client_programs()
    return {
        'run_rust': str('rust' in checks).lower(),
        'run_generated': str('generated' in checks).lower(),
        'landing_python': str('python' in checks or bool(tests.python)).lower(),
        'landing_typescript': str('typescript' in checks or bool(tests.typescript)).lower(),
        'jobs': line_of_the_jobs(['contract-check', 'rust-fmt', *(job for check, job in JOBS_OF_A_CHECK.items() if check in checks)]).removeprefix('jobs='),
        'run_typescript_codegen': str('typescript_codegen' in checks).lower(),
        'run_fault_harness': str('fault_harness' in checks).lower(),
        'core_tests': ' '.join(core.filters),
        'core_test_crates': unit_test_arguments(core.crates) if core.crates else '',
        'rust_client_filters': ' '.join(tests.rust_client_filters),
        'rust_client_modules': ' '.join(f'{file}::' for file in tests.rust_client_files if file not in programs),
        'rust_client_programs': ' '.join(f'--test {file}' for file in tests.rust_client_files if file in programs),
        'python_tests': ' '.join(tests.python),
        'typescript_tests': ' '.join(tests.typescript),
        'ci_script_tests': ' '.join(tests.ci_scripts),
    }


def merge_base(base: str) -> str | None:
    found = subprocess.run(['git', 'merge-base', base, 'HEAD'], cwd=REPOSITORY, capture_output=True, text=True, check=False)
    return found.stdout.strip() if found.returncode == 0 else None


def changed_paths(since: str) -> tuple[str, ...]:
    """The paths that HEAD changes against the commit `since`, of a renamed file both names."""
    listed = subprocess.run(
        ['git', 'diff', '--name-only', '--no-renames', '-z', since, 'HEAD'], cwd=REPOSITORY, capture_output=True, text=True, check=True
    )
    return tuple(path for path in listed.stdout.split('\0') if path)


def main() -> int:
    parser = argparse.ArgumentParser(description='Plan the checks and the tests of a landing run.')
    parser.add_argument('--base', required=True, help='the ref that the branch lands on')
    asked = parser.add_mutually_exclusive_group(required=True)
    asked.add_argument('--tests', help='the names of the tests, or none')
    asked.add_argument('--guards', action='store_true', help='print the guards of the changed paths, each as one JSON object')
    arguments = parser.parse_args()
    if not arguments.guards:
        tests = named_tests(arguments.tests.split(), REPOSITORY)
        if isinstance(tests, NameRefused):
            print(f'::error::{tests.name or "no test"}: {tests.cause}', file=sys.stderr)
            return EXIT_REFUSED
    since = merge_base(arguments.base)
    if since is None:
        print(f'::error::git finds no merge base of HEAD and {arguments.base}', file=sys.stderr)
        return EXIT_REFUSED
    if arguments.guards:
        for guard, path in guards_in(select_change(REPOSITORY, since)):
            print(json.dumps({'name': guard.name, 'because': path, 'command': guard.command, 'server': guard.server}))
        return 0
    paths = changed_paths(since)
    core_crates = read_core_crates(REPOSITORY)
    if isinstance(core_crates, CrateListRefused):
        print(f'::error::{core_crates.entry}: {core_crates.cause}', file=sys.stderr)
        return EXIT_REFUSED
    checks = checks_in(select_change(REPOSITORY, since))
    tests = with_the_guards_of(paths, tests)
    filters = check_filters(core_filters_of(checks, tests), tests.rust_client_filters, core_crates, REPOSITORY)
    if isinstance(filters, NameRefused):
        print(f'::error::{filters.name}: {filters.cause}', file=sys.stderr)
        return EXIT_REFUSED
    core, undecided = filters
    print(f'{len(paths)} changed paths against {arguments.base}')
    for check in CHECKS:
        print(f'- {check}: ' + (f'runs, because of {checks[check]}' if check in checks else 'does not run'))
    outputs = outputs_of(checks, tests, core)
    for name in ('core_tests', 'core_test_crates', 'rust_client_filters', 'rust_client_modules', 'rust_client_programs', 'python_tests', 'typescript_tests', 'ci_script_tests'):
        if outputs[name]:
            print(f'- {name}: {outputs[name]}')
    for name in undecided:
        print(f'- note: the source does not decide whether a test has `{name}` in its name; its job fails when none has')
    written = os.environ.get('GITHUB_OUTPUT')
    if written:
        with open(written, 'a', encoding='utf-8') as handle:
            handle.writelines(f'{name}={value}\n' for name, value in outputs.items())
    return 0


if __name__ == '__main__':
    sys.exit(main())
