"""The list of the core crates (core/tests/fixtures/crates.toml): it is whole, the scripts that read it serve each crate, and
each command of ci/ names a crate that has its tests."""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import tomllib
from functools import cache
from pathlib import Path

import core_crates
import pytest
from core_crates import CoreCrate, CrateListRefused
from rust_test_names import CrateTests, Match, read_crate

REPOSITORY = core_crates.REPOSITORY
SCRIPTS = REPOSITORY / '.github/scripts'


def listed_crates() -> tuple[CoreCrate, ...]:
    crates = core_crates.read_core_crates(REPOSITORY)
    assert not isinstance(crates, CrateListRefused), crates
    return crates


def manifest_of(folder: str) -> dict[str, object]:
    return tomllib.loads((REPOSITORY / folder / 'Cargo.toml').read_text(encoding='utf-8'))


# --- The list ------------------------------------------------------------------------------------------------------------------


def test_each_library_below_core_is_in_the_list_or_has_a_reason() -> None:
    other = tomllib.loads((REPOSITORY / core_crates.CRATE_LIST).read_text(encoding='utf-8'))['other_libraries']
    manifests = [REPOSITORY / 'core/Cargo.toml', *(REPOSITORY / 'core').glob('*/Cargo.toml')]
    libraries = {
        manifest.parent.relative_to(REPOSITORY).as_posix() for manifest in manifests if (manifest.parent / 'src/lib.rs').is_file()
    }
    assert {crate.folder for crate in listed_crates()} | set(other) == libraries
    assert not {crate.folder for crate in listed_crates()} & set(other)
    assert all(reason.strip() for reason in other.values())


@pytest.mark.parametrize('crate', listed_crates(), ids=lambda crate: crate.package)
def test_an_entry_agrees_with_the_manifest_of_its_crate(crate: CoreCrate) -> None:
    manifest = manifest_of(crate.folder)
    assert manifest['package']['name'] == crate.package
    assert manifest.get('lib', {}).get('name', crate.library) == crate.library
    assert set(crate.test_features) <= set(manifest.get('features', {}))


def test_a_top_level_module_belongs_to_one_crate() -> None:
    # A `mod name;` line has a file. An inline module of `core/src/lib.rs` only gives paths of the lower crates again.
    owners: dict[str, list[str]] = {}
    for crate in listed_crates():
        text = (REPOSITORY / crate.root_file).read_text(encoding='utf-8')
        for name in re.findall(r'^\s*(?:pub(?:\([^)]*\))? )?mod (\w+);', text, re.MULTILINE):
            owners.setdefault(name, []).append(crate.package)
    assert {name: crates for name, crates in owners.items() if len(set(crates)) > 1} == {}


ENTRY = '[[crate]]\npackage = "a"\nfolder = "a"\ntest_features = []\n'


@pytest.mark.parametrize(
    ('text', 'entry', 'cause'),
    [
        ('', core_crates.CRATE_LIST, 'it names no crate'),
        ('[[crate]]\npackage = "a"\n', 'entry 1', 'it has package, folder and test_features, and nothing else'),
        (f'{ENTRY}more = 1\n', 'entry 1', 'it has package, folder and test_features, and nothing else'),
        (ENTRY.replace('[]', '[1]'), 'a', 'test_features is a list of texts'),
        (ENTRY + ENTRY, 'a', 'it stands twice in the list'),
    ],
)
def test_a_list_that_is_not_valid_is_refused(tmp_path: Path, text: str, entry: str, cause: str) -> None:
    path = tmp_path / core_crates.CRATE_LIST
    path.parent.mkdir(parents=True)
    path.write_text(text, encoding='utf-8')
    assert core_crates.read_core_crates(tmp_path) == CrateListRefused(entry, cause)


def test_the_arguments_name_each_crate_and_only_its_own_features() -> None:
    crates = (CoreCrate('a', 'a', ('x', 'y')), CoreCrate('b', 'b', ()))
    assert core_crates.package_arguments(crates) == '-p a -p b'
    assert core_crates.unit_test_arguments(crates) == '-p a -p b --features a/x,a/y'
    assert core_crates.unit_test_arguments(crates[1:]) == '-p b'


# --- The build and the run of the programs ----------------------------------------------------------------------------------------

LIST_OF_TWO = """\
[[crate]]
package = "one-crate"
folder = "one"
test_features = ["web"]
[[crate]]
package = "two-crate"
folder = "two"
test_features = []
"""
# A test program: `--list` prints its tests that have the filter in their names, a run prints its folder and its arguments.
PROGRAM = """\
#!/usr/bin/env bash
case " $* " in
  *" --ignored "*) exit 0 ;;
  *" --list "*)
    filter=""
    for argument in "$@"; do case "$argument" in -*) ;; *) filter="$argument" ;; esac; done
    for name in {tests}; do case "$name" in *"$filter"*) echo "$name: test" ;; esac; done ;;
  *) echo "{package} in $(basename "$PWD"): $*"; {run} ;;
esac
"""
CARGO = """\
#!/usr/bin/env bash
echo "$@" > "$CARGO_CALL"
cat "$CARGO_MESSAGES"
"""


def executable(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')
    path.chmod(0o755)
    return path


def built_archive(root: Path, first: str = 'exit 0', named: tuple[str, ...] = ('one_crate', 'two_crate')) -> subprocess.CompletedProcess[str]:
    """Runs build-core-tests.sh in a repository of two crates, with a cargo that names the programs of `named`."""
    for name in ('build-core-tests.sh', 'run-core-tests.sh', 'require-tests.sh', 'core_crates.py'):
        (root / '.github/scripts').mkdir(parents=True, exist_ok=True)
        shutil.copy2(SCRIPTS / name, root / '.github/scripts' / name)
    (root / core_crates.CRATE_LIST).parent.mkdir(parents=True)
    (root / core_crates.CRATE_LIST).write_text(LIST_OF_TWO, encoding='utf-8')
    messages: list[str] = []
    for library, folder, tests, run in [('one_crate', 'one', 'alpha::a shared::a', first), ('two_crate', 'two', 'beta::b shared::b', 'exit 0')]:
        (root / folder).mkdir()
        text = PROGRAM.replace('{tests}', tests).replace('{package}', library).replace('{run}', run)
        program = executable(root / 'target' / library, text)
        artifact = {'reason': 'compiler-artifact', 'profile': {'test': True}, 'target': {'name': library}, 'executable': str(program)}
        # The library itself has the same name and no program.
        messages.append(json.dumps(artifact | {'profile': {'test': False}, 'executable': None}))
        if library in named:
            messages.append(json.dumps(artifact))
    (root / 'messages').write_text('\n'.join(messages), encoding='utf-8')
    executable(root / 'bin/cargo', CARGO)
    environment = os.environ | {
        'PATH': f'{root / "bin"}:{os.environ["PATH"]}', 'CARGO_MESSAGES': str(root / 'messages'), 'CARGO_CALL': str(root / 'call'),
    }
    return subprocess.run(
        [str(root / '.github/scripts/build-core-tests.sh'), str(root / 'out/tests.tar.zst')],
        capture_output=True, text=True, check=False, env=environment, timeout=60,
    )


def run_archive(root: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(root / '.github/scripts/run-core-tests.sh'), str(root / 'out/tests.tar.zst'), *arguments],
        capture_output=True, text=True, check=False, timeout=60,
    )


def test_the_build_compiles_all_crates_in_one_call_and_each_program_runs_in_its_folder(tmp_path: Path) -> None:
    built = built_archive(tmp_path)
    assert built.returncode == 0, built.stderr
    called = (tmp_path / 'call').read_text(encoding='utf-8')
    assert called.startswith('test -p one-crate -p two-crate --features one-crate/web --lib --no-run ')
    ran = run_archive(tmp_path, '--test-threads', '4', 'shared::')
    assert ran.returncode == 0, ran.stderr
    assert ran.stdout.splitlines() == ['one_crate in one: --test-threads 4 shared::', 'two_crate in two: --test-threads 4 shared::']


def test_a_build_without_the_program_of_a_crate_is_red(tmp_path: Path) -> None:
    built = built_archive(tmp_path, named=('one_crate',))
    assert built.returncode == 1
    assert 'cargo named no single test program of two-crate' in built.stderr


def test_a_filter_needs_a_test_in_one_of_the_programs(tmp_path: Path) -> None:
    assert built_archive(tmp_path).returncode == 0
    assert run_archive(tmp_path, 'beta::').returncode == 0
    refused = run_archive(tmp_path, 'gamma::')
    assert refused.returncode == 1
    assert "no test that runs has 'gamma::' in its name" in refused.stderr


def test_a_red_program_makes_the_run_red_and_the_next_one_runs_too(tmp_path: Path) -> None:
    assert built_archive(tmp_path, first='exit 101').returncode == 0
    ran = run_archive(tmp_path)
    assert ran.returncode == 101
    assert 'two_crate in two' in ran.stdout


def test_a_stop_signal_ends_the_program_and_starts_no_other_one(tmp_path: Path) -> None:
    # The program sends the signal to the shell that runs it, and then waits for its own.
    assert built_archive(tmp_path, first='kill -TERM $PPID; exec sleep 50').returncode == 0
    ran = run_archive(tmp_path)
    assert ran.returncode == 143
    assert 'two_crate in two' not in ran.stdout


# --- The commands of ci/ ----------------------------------------------------------------------------------------------------------


def commands() -> list[tuple[str, str]]:
    """Each cargo command of the test map and of the revert checks, with its name."""
    test_map = tomllib.loads((REPOSITORY / 'ci/test-map.toml').read_text(encoding='utf-8'))
    found = [(f'test-map: {name}', group['command']) for name, group in test_map['groups'].items()]
    for file in ('revert-checks', 'revert-checks-merged'):
        document = tomllib.loads((REPOSITORY / f'ci/{file}.toml').read_text(encoding='utf-8'))
        found += [(f'{file}: {check["id"]}', check['command']) for check in document.get('check', [])]
    return [(name, command) for name, command in found if 'cargo test' in command]


@cache
def names_in(root_file: str) -> CrateTests:
    return read_crate(REPOSITORY / root_file)


VALUE_FOLLOWS = frozenset({'--skip', '--test-threads', '--features', '--test', '-p', '--manifest-path'})


def faults_of(command: str, crates: tuple[CoreCrate, ...]) -> list[str]:
    """What is wrong with the crate, the features or the name filters of a command that runs library tests of the core."""
    words = shlex.split(command)
    named = [words[index + 1] for index, word in enumerate(words) if word == '-p']
    chosen = [crate for crate in crates if crate.package in named]
    other = [package for package in named if package.startswith('perennial-core') and package not in {crate.package for crate in crates}]
    # The tests of these crates have no place in the list: a crate of macros, and the scans of core/tests/.
    unlisted = {'perennial-core-derive', 'perennial-core-source-scans', 'perennial-core-store-scans'}
    faults = [f'{package} is not in {core_crates.CRATE_LIST}' for package in other if package not in unlisted]
    features = [name for index, word in enumerate(words) if word == '--features' for name in words[index + 1].split(',')]
    known = {name for crate in chosen for name in manifest_of(crate.folder).get('features', {})}
    known |= {f'{crate.package}/{name}' for crate in chosen for name in manifest_of(crate.folder).get('features', {})}
    if chosen:
        faults += [f'no feature {name} in {", ".join(named)}' for name in features if name not in known]
    if not chosen or '--lib' not in words:
        return faults
    behind = words[words.index('--lib') + 1:]
    filters = [word for before, word in zip(['--lib', *behind], behind) if not word.startswith('-') and before not in VALUE_FOLLOWS]
    for name in filters:
        if not {names_in(crate.root_file).match(name) for crate in chosen} & {Match.RUNS, Match.UNDECIDED}:
            faults.append(f'no test that runs has {name} in its name in {", ".join(named)}')
    return faults


def test_each_command_names_a_crate_of_the_core_that_has_its_features_and_its_tests() -> None:
    crates = listed_crates()
    checked = commands()
    assert sum(' -p perennial-core' in command for _, command in checked) > 200
    faults = {name: found for name, command in checked if (found := faults_of(command, crates))}
    assert faults == {}


@pytest.mark.parametrize(
    ('command', 'fault'),
    [
        ('cargo test -p perennial-core-gone --lib -- broker::', 'perennial-core-gone is not in core/tests/fixtures/crates.toml'),
        ('cargo test -p perennial-core --features gone --lib web::', 'no feature gone in perennial-core'),
        ('cargo test -p perennial-core --lib -- a_module_that_is_gone:: --test-threads 4', 'no test that runs has a_module_that_is_gone:: in its name in perennial-core'),
    ],
)
def test_a_command_with_a_wrong_crate_feature_or_test_is_found(command: str, fault: str) -> None:
    assert faults_of(command, listed_crates()) == [fault]
