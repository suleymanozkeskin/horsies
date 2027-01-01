"""The suites of a fast rehearsal: an unknown path starts every suite, and no beginning of the map is stale."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

import rehearsal_suites
from rehearsal_suites import ALL, SUITES_OF_PATHS, chosen, suites_of

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ('path', 'suites'),
    [
        ('clients/python/perennial/_app.py', ('python',)),
        ('clients/python/bridge/src/app_code.rs', ('python',)),
        ('clients/typescript/bridge/src/call/operation.rs', ('typescript',)),
        ('clients/rust/perennial/src/client.rs', ('rust',)),
        ('website/src/content/docs/cli.md', ('python', 'typescript')),
        ('core/store/baseline/0001_schema.sql', ALL),
        ('spec/model/catalog.toml', ALL),
        ('Cargo.lock', ALL),
        ('.github/workflows/tests.yml', ALL),
        ('scripts/run_scenarios.py', ALL),
        ('crossclient/bounds_core_inventory.tsv', ALL),
        ('a-new-folder/file', ALL),
        ('clients/go/main.go', ALL),
    ],
)
def test_a_path_starts_its_suites_and_an_unknown_one_all(path: str, suites: tuple[str, ...]) -> None:
    assert suites_of(path) == suites


def test_the_map_names_only_suites_and_paths_that_are_there_and_never_the_core() -> None:
    for beginning, suites in SUITES_OF_PATHS.items():
        assert (ROOT / beginning).is_dir() if beginning.endswith('/') else (ROOT / beginning).is_file(), beginning
        assert suites and set(suites) < set(ALL) and tuple(sorted(suites)) == suites, beginning
        # Only a path that no other suite reads may leave a suite out, and every suite stands on the core.
        assert 'core' not in suites, beginning


def test_several_paths_start_the_suites_of_each() -> None:
    assert list(chosen(['clients/rust/a.rs', 'CHANGELOG.md'])) == ['python', 'rust', 'typescript']
    assert chosen([]) == {}


def test_no_base_and_a_base_that_is_no_ancestor_start_every_suite() -> None:
    assert tuple(rehearsal_suites.choose('HEAD', '')) == ALL
    assert tuple(rehearsal_suites.choose('HEAD', '0' * 40)) == ALL
    assert rehearsal_suites.choose('HEAD', 'HEAD') == {}


def test_no_client_reads_a_source_file_of_another_one() -> None:
    """The map lets a change of one client leave out the suites of the others. So no build of a client may take a crate of another."""
    clients = ('python', 'rust', 'typescript')
    for client in clients:
        others = '|'.join(f'clients/{other}|\\.\\./{other}/' for other in clients if other != client)
        found = subprocess.run(
            ['git', 'grep', '-lE', f'path *= *".*({others})', '--', f'clients/{client}/**/Cargo.toml'], cwd=ROOT, capture_output=True, text=True
        )
        assert found.stdout == '', client


def test_only_the_unit_tests_of_python_read_files_of_another_client() -> None:
    found = subprocess.run(
        ['git', 'grep', '-nE', "'clients/(typescript|rust)/", '--', 'clients/python/tests/*.py'], cwd=ROOT, capture_output=True, text=True
    )
    readers = {line.split(':', 1)[0] for line in found.stdout.splitlines()}
    assert readers, 'the pattern finds no reader any more'
    # The fast rehearsal has these folders as suites of Python alone.
    alone = ('integration/', 'extension/', 'e2e/scenarios/', 'e2e/statement_costs/')
    assert not [reader for reader in readers if reader.removeprefix('clients/python/tests/').startswith(alone)]
