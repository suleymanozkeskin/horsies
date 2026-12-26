"""Plans a landing run of tests.yml: the checks that the changed paths need, and the tests that the caller names.

    python3 -I .github/scripts/landing_plan.py --base <ref> --tests '<names>'

A name in `--tests` is one of these, with spaces or line ends between them:
- a filter of the core library tests:       workflow_engine::signals::tests
- a filter of the Rust client library:      horsies::compile::tests
- a test file of the Rust client:           clients/rust/horsies/tests/caller_transaction_e2e.rs
- a pytest file or node id:                 clients/python/tests/unit/test_codec.py::test_round_trip
- a test file of the TypeScript client:     clients/typescript/tests/integration/lost_call_parse.test.ts
or the one word `none`, for a change that no test can show, such as a text.

The files of core/tests/ that need no database server have no form here: each change of Rust code runs them all.

It prints the plan, and writes it to $GITHUB_OUTPUT. A changed path that no check knows starts every check.
Exit codes: 0 the plan is written, 2 a name is not one of these or names nothing, or git finds no merge base.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
EXIT_REFUSED: Final[int] = 2

# The paths that each check reads. One that ends with `/` stands for everything below that folder.
CHECKS: Final[dict[str, tuple[str, ...]]] = {
    'rust': (
        '.cargo/', 'Cargo.lock', 'Cargo.toml', 'clippy.toml', 'rust-toolchain.toml', 'rustfmt.toml', 'core/', 'clients/rust/',
        'clients/python/bridge/', 'clients/python/codegen/', 'clients/typescript/bridge/', 'clients/typescript/codegen/',
        'tools/contract-check/', 'webui/src/', 'deploy/',
    ),
    'generated': (
        'Cargo.lock', 'Cargo.toml', 'rustfmt.toml', 'core/', 'clients/', 'scripts/', 'spec/', 'tools/', 'website/', 'CHANGELOG.md',
        'crossclient/',
    ),
    'python': ('clients/python/', 'spec/python/', 'spec/model/', 'spec/programs/'),
    'typescript': (
        'clients/typescript/', 'spec/typescript/', 'spec/model/', 'spec/programs/', 'website/src/content/docs/typescript/',
        'crossclient/', 'faults/tier1/clients/typescript/',
    ),
}
# Known paths that none of the checks reads: named tests show a change of them, or the full run does.
READ_BY_NO_CHECK: Final[tuple[str, ...]] = (
    'CONTRIBUTING.md', 'DOCUMENTATION_STANDARD.md', 'README.md', 'ci/', 'faults/', 'webui/',
)

# The core tests that compare a generated or recorded file with the code. They run with every change of Rust code.
GUARDS_OF_GENERATED_FILES: Final[tuple[str, ...]] = (
    'operations::wire::tests::answer_fixtures::the_',
    'events::tests::the_contract_is_the_snapshot_of_its_version',
    'web::page_contract_tests::',
    'telemetry::catalog::tests::the_catalog_is_its_snapshot',
)

# The files of core/tests/ that need a database server. Each other file there reads the source or the public surface of
# the core, so a change of any Rust file can break it, and its author does not know which one to name.
CORE_TEST_FILES_WITH_A_SERVER: Final[frozenset[str]] = frozenset({'db_statement_layer', 'listener_contract'})


@dataclass(frozen=True, slots=True)
class NamedTests:
    core: tuple[str, ...]
    rust_client_filters: tuple[str, ...]
    rust_client_files: tuple[str, ...]
    python: tuple[str, ...]
    typescript: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NameRefused:
    name: str
    cause: str


def covers(pattern: str, path: str) -> bool:
    return path.startswith(pattern) if pattern.endswith('/') else path == pattern


def checks_of(paths: Sequence[str]) -> dict[str, str]:
    """Each check that `paths` need, with the first path that asks for it."""
    needed: dict[str, str] = {}
    for path in paths:
        readers = [check for check, patterns in CHECKS.items() if any(covers(pattern, path) for pattern in patterns)]
        if not readers and not any(covers(pattern, path) for pattern in READ_BY_NO_CHECK):
            return dict.fromkeys(CHECKS, f'{path}, which no check knows')
        for check in readers:
            needed.setdefault(check, path)
    return needed


def named_tests(names: Sequence[str], repository: Path) -> NamedTests | NameRefused:
    if not names:
        return NameRefused('', 'a landing run names its tests, or says `none`')
    if tuple(names) == ('none',):
        return NamedTests((), (), (), (), ())
    core: list[str] = []
    client_filters: list[str] = []
    client_files: list[str] = []
    python: list[str] = []
    typescript: list[str] = []
    for name in names:
        file = name.partition('::')[0]
        if file.endswith(('.test.ts', '.py', '.rs')):
            if not (repository / file).is_file():
                return NameRefused(name, 'there is no such file; a path begins at the root of the repository')
            if file.startswith('clients/typescript/tests/') and name == file:
                typescript.append(name.removeprefix('clients/typescript/'))
            elif file.startswith('clients/python/tests/') and file.endswith('.py'):
                python.append(name)
            elif re.fullmatch(r'clients/rust/horsies/tests/\w+\.rs', name):
                client_files.append(Path(name).stem)
            elif re.fullmatch(r'core/tests/\w+\.rs', file) and Path(file).stem not in CORE_TEST_FILES_WITH_A_SERVER:
                return NameRefused(name, 'it runs with each change of Rust code, so leave its name out')
            else:
                return NameRefused(name, 'no landing job runs this file')
        elif re.fullmatch(r'horsies::[\w:]+', name):
            client_filters.append(name.removeprefix('horsies::'))
        elif re.fullmatch(r'\w[\w:]*', name) and name != 'none':
            core.append(name)
        else:
            return NameRefused(name, 'it is no test name')
    return NamedTests(tuple(core), tuple(client_filters), tuple(client_files), tuple(python), tuple(typescript))


def core_test_files(repository: Path) -> tuple[str, ...]:
    """The files of core/tests/ that run with each change of Rust code, by the names of their test targets."""
    manifest = tomllib.loads((repository / 'core' / 'Cargo.toml').read_text(encoding='utf-8'))
    return tuple(target['name'] for target in manifest['test'] if target['name'] not in CORE_TEST_FILES_WITH_A_SERVER)


def outputs_of(checks: dict[str, str], tests: NamedTests, core_files: Sequence[str]) -> dict[str, str]:
    """The lines for $GITHUB_OUTPUT. The names hold no space, so a space stands between two of them."""
    core = (*(GUARDS_OF_GENERATED_FILES if 'rust' in checks else ()), *tests.core)
    client = [f'--test {file}' for file in tests.rust_client_files]
    return {
        'run_rust': str('rust' in checks).lower(),
        'run_generated': str('generated' in checks).lower(),
        'landing_python': str('python' in checks or bool(tests.python)).lower(),
        'landing_typescript': str('typescript' in checks or bool(tests.typescript)).lower(),
        'core_tests': ' '.join(core),
        'core_test_files': ' '.join(f'--test {file}' for file in core_files) if 'rust' in checks else '',
        'rust_client_filters': ' '.join(tests.rust_client_filters),
        'rust_client_files': ' '.join(client),
        'python_tests': ' '.join(tests.python),
        'typescript_tests': ' '.join(tests.typescript),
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


def main() -> int:
    parser = argparse.ArgumentParser(description='Plan the checks and the tests of a landing run.')
    parser.add_argument('--base', required=True, help='the ref that the branch lands on')
    parser.add_argument('--tests', required=True, help='the names of the tests, or none')
    arguments = parser.parse_args()
    tests = named_tests(arguments.tests.split(), REPOSITORY)
    if isinstance(tests, NameRefused):
        print(f'::error::{tests.name or "no test"}: {tests.cause}', file=sys.stderr)
        return EXIT_REFUSED
    paths = changed_paths(arguments.base)
    if paths is None:
        print(f'::error::git finds no merge base of HEAD and {arguments.base}', file=sys.stderr)
        return EXIT_REFUSED
    checks = checks_of(paths)
    print(f'{len(paths)} changed paths against {arguments.base}')
    for check in CHECKS:
        print(f'- {check}: ' + (f'runs, because of {checks[check]}' if check in checks else 'does not run'))
    outputs = outputs_of(checks, tests, core_test_files(REPOSITORY))
    for name in ('core_tests', 'core_test_files', 'rust_client_filters', 'rust_client_files', 'python_tests', 'typescript_tests'):
        if outputs[name]:
            print(f'- {name}: {outputs[name]}')
    written = os.environ.get('GITHUB_OUTPUT')
    if written:
        with open(written, 'a', encoding='utf-8') as handle:
            handle.writelines(f'{name}={value}\n' for name, value in outputs.items())
    return 0


if __name__ == '__main__':
    sys.exit(main())
