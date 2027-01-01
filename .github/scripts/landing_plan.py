"""Plans a landing run of tests.yml: the checks that the changed paths need, and the tests that the caller names.

    python3 -I .github/scripts/landing_plan.py --base <ref> --tests '<names>'

A name in `--tests` is one of these, with spaces or line ends between them:
- a filter of the core library tests:       workflow_engine::signals::tests
- a filter of the Rust client library:      perennial::compile::tests
- a test file of the Rust client:           clients/rust/perennial/tests/caller_transaction_e2e.rs
  (tests/client_integration.rs stands for the program with all files that have none of their own)
- a pytest file or node id:                 clients/python/tests/unit/test_codec.py::test_round_trip
- a test file of the TypeScript client:     clients/typescript/tests/integration/lost_call_parse.test.ts
- a test file or node id of the CI scripts: .github/scripts/test_run_scopes.py, ci/test_select_tests.py
or the one word `none`, for a change that no test can show, such as a text.

A filter must have a test in the source of its crate that runs. For the core that is one of the crates of
core/tests/fixtures/crates.toml, and the job compiles only the crates that have a named test. A name that the source does not
decide, as of a test that a macro makes, is allowed, and the plan says so: the job itself fails when no test has it.

    python3 -I .github/scripts/landing_plan.py --base <ref> --guards

prints one JSON object for each guard of the changed paths (GUARDS_OF_FILES), with its name, the first path that asks for it and
its command, and nothing else. A command runs from the root of the repository; it needs a PostgreSQL server where `server` is true.

It prints the plan, and writes it to $GITHUB_OUTPUT. A changed path that no check knows starts every check.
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
sys.path.insert(0, str(Path(__file__).resolve().parent))

from core_crates import CoreCrate, CrateListRefused, read_core_crates, unit_test_arguments
from rust_test_names import Match, read_crate

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
EXIT_REFUSED: Final[int] = 2
# The root file of the crate whose library tests a filter chooses. Those of the core: core_crates.py.
RUST_CLIENT_LIBRARY: Final[str] = 'clients/rust/perennial/src/lib.rs'

# The paths that each check reads. One that ends with `/` stands for everything below that folder.
CHECKS: Final[dict[str, tuple[str, ...]]] = {
    'rust': (
        '.cargo/', 'Cargo.lock', 'Cargo.toml', 'clippy.toml', 'rust-toolchain.toml', 'rustfmt.toml', 'core/', 'clients/rust/',
        'clients/python/bridge/', 'clients/python/codegen/', 'clients/typescript/bridge/', 'clients/typescript/codegen/',
        'tools/contract-check/', 'webui/src/', 'deploy/', '.github/scripts/build-core-tests.sh', '.github/scripts/cargo-test.sh',
        '.github/scripts/contract-check.sh', '.github/scripts/core_crates.py', '.github/scripts/require-tests.sh', '.github/scripts/run-core-tests.sh',
    ),
    'generated': (
        'Cargo.lock', 'Cargo.toml', 'rustfmt.toml', 'core/', 'clients/', 'scripts/', 'spec/', 'tools/', 'website/', 'CHANGELOG.md',
        'crossclient/', '.github/release-platforms.json', '.github/scripts/check-generated-files.sh', '.github/scripts/core_crates.py',
    ),
    'python': ('clients/python/', 'spec/python/', 'spec/model/', 'spec/programs/'),
    'typescript': (
        'clients/typescript/', 'spec/typescript/', 'spec/model/', 'spec/programs/', 'website/src/content/docs/typescript/',
        'crossclient/', 'faults/tier1/clients/typescript/', '.github/image-copies.json', '.github/release-platforms.json',
    ),
    # The page and its committed build, which the core embeds.
    'webui': ('webui/', 'core/webui-dist/', 'core/THIRD_PARTY_LICENSES', 'licences/'),
    # The inputs of perennial-typescript-codegen: the core crates that it depends on, its own crate with its model, the
    # version in package.json, and the files that it writes (a hand edit of one).
    'typescript_codegen': (
        '.cargo/', 'Cargo.lock', 'Cargo.toml', 'rust-toolchain.toml', 'core/', 'clients/typescript/codegen/',
        'clients/typescript/perennial/package.json', 'clients/typescript/perennial/src/_catalog/',
        'clients/typescript/perennial/src/engine/reason_codes.ts',
    ),
    # The crates that are workspaces of their own (check-outside-crates.sh lists them), and what they are built from. No command
    # on the root workspace compiles them. Of the core: its model and its root, whose names they use. The full run has every change.
    'outside_crates': (
        '.cargo/', 'Cargo.toml', 'rust-toolchain.toml', 'core/model/', 'core/src/lib.rs', 'core/Cargo.toml', 'clients/rust/',
        'spec/rust/', 'spec/programs/rust/', 'spec/tests/rust/', 'crossclient/cross_language/rust/', 'faults/tier1/clients/rust/', 'tools/end-path-bench/rust/',
        '.github/scripts/check-outside-crates.sh', '.github/scripts/surface-cargo.sh',
        'website/src/content/docs/rust/',  # clients/rust/tests/docs-check compiles the examples of these pages
    ),
    # The unit tests of the fault harness compare its numbers with the constants in the sources of the core.
    'fault_harness': ('core/', 'faults/', '.github/workflows/fault-suite.yml'),
}
# The tests of the CI scripts that guard a file. A file of this table is a known path, also when none of the checks reads it.
PLANNER_TESTS: Final[tuple[str, ...]] = ('.github/scripts/test_landing_plan.py', '.github/scripts/test_run_scopes.py')
SCRIPT_TESTS_OF_PATH: Final[dict[str, tuple[str, ...]]] = {
    '.github/workflows/fault-suite.yml': (
        '.github/scripts/test_group_verify.py', '.github/scripts/test_images.py', '.github/scripts/test_copy_images.py',
        '.github/scripts/test_steps_fail_through_a_pipe.py',
    ),
    '.github/scripts/landing_plan.py': PLANNER_TESTS,
    '.github/scripts/test_landing_plan.py': PLANNER_TESTS,
}
# Known paths that none of the checks reads: named tests show a change of them, or the full run does.
READ_BY_NO_CHECK: Final[tuple[str, ...]] = (
    'CONTRIBUTING.md', 'DOCUMENTATION_STANDARD.md', 'README.md', 'ci/', 'docs/',
    '.github/dependabot.yml', '.github/rulesets/',
    # The workflows that no landing starts. tests.yml is not one of them: see COMMANDS_OF_THE_CHECKS.
    *(f'.github/workflows/{name}.yml' for name in (
        'copy-images', 'coverage', 'deploy-docs', 'group-verify', 'group-verify-revert', 'performance', 'publish-crate', 'release', 'tests-full',
        'typescript-packages', 'typescript-registry-check', 'worker-on-musl',
    )),
    # The scripts of the jobs that no landing starts, and of the plan itself. A new script is unknown until it has its place.
    *(f'.github/scripts/{name}' for name in (
        'add-swap.sh', 'copy-images.sh', 'crossclient-unit.sh', 'every_test_file_passed.py', 'group-verify-step.sh', 'group_verify.py', 'musl_rows.py',
        'prepare-test-server.sh', 'python-generated.sh', 'python-integration.sh', 'release-evidence-diff.sh', 'release-evidence-files.txt', 'release_crates.py',
        'repeated_code.py', 'retry_release.py', 'rust_test_names.py', 'scenario-server.sh', 'worker-on-musl.sh',
    )),
)
# The tests of the CI scripts. Each landing runs all of them, so a change of one needs no check.
CI_SCRIPT_TEST: Final[re.Pattern[str]] = re.compile(r'(?:\.github/scripts|ci)/test_\w+\.py')
# The file with the commands of the checks. A change of it starts each check but the crates outside the workspace: their command is
# one script, check-outside-crates.sh, which has its place above.
COMMANDS_OF_THE_CHECKS: Final[str] = '.github/workflows/tests.yml'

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
    are green."""

    name: str
    # The files that it reads, and its own. One that ends with `/` stands for everything below that folder.
    reads: tuple[str, ...]
    command: tuple[str, ...]
    server: bool


PYTEST: Final[tuple[str, ...]] = ('uv', 'run', '--project', 'clients/python', '--no-sync', '--offline', 'python', '-m', 'pytest', '-q', '-p', 'no:cacheprovider')
GUARDS_OF_FILES: Final[tuple[GuardOfFiles, ...]] = (
    # The labels and the event fields that a metric can have: the crate, and the model with the kinds and the events.
    GuardOfFiles(
        'the metric labels and the text fields of the events', ('core/telemetry/', 'core/model/'),
        ('cargo', 'test', '--offline', '-p', 'perennial-core-telemetry', '--lib'), False,
    ),
    GuardOfFiles(
        'the alerts and the dashboard against the metric catalog',
        (
            'deploy/', 'core/telemetry/src/telemetry/catalog_snapshot.txt', 'clients/python/tests/deploy_checks.py',
            'clients/python/tests/unit/test_deploy_files_against_catalog.py',
        ),
        (*PYTEST, 'clients/python/tests/unit/test_deploy_files_against_catalog.py'), False,
    ),
    GuardOfFiles(
        'the functions of the Python library that may raise',
        ('clients/python/perennial/', 'clients/python/tests/unit/test_raise_discipline.py'),
        (*PYTEST, 'clients/python/tests/unit/test_raise_discipline.py'), False,
    ),
    GuardOfFiles(
        'the types of the Python client, its tools and its tests', ('clients/python/',), ('clients/python/tools/typecheck.sh',), False,
    ),
    GuardOfFiles(
        'the public enums of the Rust client are exhaustive',
        ('clients/rust/perennial/src/', 'spec/rust/perennial/src/', 'clients/rust/tests/surface/'),
        ('cargo', 'test', '--offline', '--manifest-path', 'clients/rust/tests/surface/Cargo.toml', '--test', 'exhaustive_enums'), False,
    ),
    GuardOfFiles(
        'the lint of the TypeScript client: dropped outcomes, thrown values and switch cases', ('clients/typescript/',),
        ('node', 'clients/typescript/eslint-plugin/lint-client.ts'), False,
    ),
    GuardOfFiles(
        'Oxlint on the TypeScript client, its tests and its examples', ('clients/typescript/',),
        ('bun', 'run', '--cwd', 'clients/typescript', 'lint'), False,
    ),
    GuardOfFiles(
        'the types of the TypeScript client, its tests and its examples', ('clients/typescript/',),
        ('bun', '--cwd', 'clients/typescript', 'check'), False,
    ),
    GuardOfFiles(
        'the schema cases and the row rules', ('core/store/baseline/', 'core/src/sql_tests/'),
        (
            'cargo', 'test', '--offline', '-p', 'perennial-core', '--features', 'web,metrics-endpoint', '--lib', '--',
            'sql_tests::v57::v57_ddl_checks', 'sql_tests::v57::v57_row_rules_equivalence_proof',
        ), True,
    ),
    # They read every source file of the core, and their program holds no crate of it.
    GuardOfFiles(
        'the scans of the source of the core', ('core/',),
        ('cargo', 'test', '--offline', '--locked', '-p', 'perennial-core-source-scans', '--test', 'source_scans'), False,
    ),
    # They read every source file of the core too. Their program holds the store and the crates below it.
    GuardOfFiles(
        'the scans of the source of the core against an installed schema', ('core/',),
        ('cargo', 'test', '--offline', '--locked', '-p', 'perennial-core-store-scans', '--test', 'store_scans'), True,
    ),
    # The program holds the whole core, but its tests read only what the statement layer and the crates below it do.
    GuardOfFiles(
        'the statement layer of the core',
        (
            'Cargo.lock', 'Cargo.toml', 'core/Cargo.toml', 'core/src/lib.rs', 'core/db/', 'core/derive/', 'core/model/', 'core/telemetry/',
            'core/tests/common/', 'core/tests/core_integration.rs', 'core/tests/db_statement_layer.rs', 'core/tests/listener_contract.rs',
        ),
        ('scripts/core_integration_tests.sh',), True,
    ),
    # Builds of two versions work on one database, so the tests pin what both must name in the same way.
    GuardOfFiles(
        'the contract of the schema: the notice channels, the functions and the stored forms',
        ('core/store/baseline/', 'core/contract/', 'tools/contract-check/'),
        ('cargo', 'test', '--offline', '-p', 'perennial-contract-check', '--lib'), False,
    ),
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


def covers(pattern: str, path: str) -> bool:
    return path.startswith(pattern) if pattern.endswith('/') else path == pattern


def checks_of(paths: Sequence[str]) -> dict[str, str]:
    """Each check that `paths` need, with the first path that asks for it."""
    needed: dict[str, str] = {}
    for path in paths:
        readers = [check for check, patterns in CHECKS.items() if any(covers(pattern, path) for pattern in patterns)]
        if path == COMMANDS_OF_THE_CHECKS:
            readers = [check for check in CHECKS if check != 'outside_crates']
        known = path in SCRIPT_TESTS_OF_PATH or CI_SCRIPT_TEST.fullmatch(path) or any(covers(pattern, path) for pattern in READ_BY_NO_CHECK)
        if not readers and not known:
            return dict.fromkeys(CHECKS, f'{path}, which no check knows')
        for check in readers:
            needed.setdefault(check, path)
    return needed


def guards_of(paths: Sequence[str]) -> tuple[tuple[GuardOfFiles, str], ...]:
    """Each guard that `paths` ask for, with the first path that asks for it."""
    found: list[tuple[GuardOfFiles, str]] = []
    for guard in GUARDS_OF_FILES:
        path = next((path for path in paths if any(covers(pattern, path) for pattern in guard.reads)), None)
        if path is not None:
            found.append((guard, path))
    return tuple(found)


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
        'run_webui': str('webui' in checks).lower(),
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


def changed_paths(base: str) -> tuple[str, ...] | None:
    """The paths that HEAD changes against its merge base with `base`, of a renamed file both names. None without a base."""
    found = subprocess.run(['git', 'merge-base', base, 'HEAD'], cwd=REPOSITORY, capture_output=True, text=True, check=False)
    if found.returncode != 0:
        return None
    listed = subprocess.run(
        ['git', 'diff', '--name-only', '--no-renames', '-z', found.stdout.strip(), 'HEAD'],
        cwd=REPOSITORY, capture_output=True, text=True, check=True,
    )
    return tuple(path for path in listed.stdout.split('\0') if path)


def print_guards(base: str) -> int:
    paths = changed_paths(base)
    if paths is None:
        print(f'::error::git finds no merge base of HEAD and {base}', file=sys.stderr)
        return EXIT_REFUSED
    for guard, path in guards_of(paths):
        print(json.dumps({'name': guard.name, 'because': path, 'command': guard.command, 'server': guard.server}))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description='Plan the checks and the tests of a landing run.')
    parser.add_argument('--base', required=True, help='the ref that the branch lands on')
    asked = parser.add_mutually_exclusive_group(required=True)
    asked.add_argument('--tests', help='the names of the tests, or none')
    asked.add_argument('--guards', action='store_true', help='print the guards of the changed paths, each as one JSON object')
    arguments = parser.parse_args()
    if arguments.guards:
        return print_guards(arguments.base)
    tests = named_tests(arguments.tests.split(), REPOSITORY)
    if isinstance(tests, NameRefused):
        print(f'::error::{tests.name or "no test"}: {tests.cause}', file=sys.stderr)
        return EXIT_REFUSED
    paths = changed_paths(arguments.base)
    if paths is None:
        print(f'::error::git finds no merge base of HEAD and {arguments.base}', file=sys.stderr)
        return EXIT_REFUSED
    core_crates = read_core_crates(REPOSITORY)
    if isinstance(core_crates, CrateListRefused):
        print(f'::error::{core_crates.entry}: {core_crates.cause}', file=sys.stderr)
        return EXIT_REFUSED
    checks = checks_of(paths)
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
