"""No crate, wheel or addon that is released has the feature `test-support` on.

The feature opens the counters, gates and fixtures of a crate of the core to the tests of another crate. Only a
dev-dependency may turn it on: with resolver 2 cargo leaves the features of a dev-dependency out of every build that
is no test build.
"""

from __future__ import annotations

import subprocess
import tomllib
from pathlib import Path
from typing import Any, Final

import pytest

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
FEATURE: Final[str] = 'test-support'
DEPENDENCY_TABLES: Final[tuple[str, ...]] = ('dependencies', 'build-dependencies')
RELEASE_FILES: Final[tuple[str, ...]] = (
    '.github/workflows/release.yml',
    '.github/workflows/publish-crate.yml',
    '.github/workflows/typescript-packages.yml',
    'clients/python/pyproject.toml',
)


def places_that_turn_it_on(
    manifest: dict[str, Any],
) -> list[str]:  # SAFETY: the values of a Cargo.toml have many types
    """The dependencies and features of `manifest` that turn the feature on in a build that is no test build. Pure."""
    found: list[str] = []
    tables = [manifest, *manifest.get('target', {}).values()]
    for table in tables:
        for kind in DEPENDENCY_TABLES:
            for name, dependency in table.get(kind, {}).items():
                if isinstance(dependency, dict) and FEATURE in dependency.get('features', []):
                    found.append(f'{kind}: {name}')
    for feature, parts in manifest.get('features', {}).items():
        if feature != FEATURE and any(part.split('/')[-1] == FEATURE for part in parts):
            found.append(f'feature: {feature}')
    return found


def manifests() -> list[str]:
    """The tracked Cargo.toml files of code that can be in a release: a crate below a folder `tests` never is."""
    listed = subprocess.run(
        ['git', 'ls-files', '--', 'Cargo.toml', '*/Cargo.toml'], cwd=REPOSITORY, capture_output=True, text=True, check=True,
    )
    return [file for file in listed.stdout.splitlines() if 'tests' not in Path(file).parts]


def test_no_manifest_turns_it_on_outside_a_test_build() -> None:
    files = manifests()
    assert {'core/Cargo.toml', 'clients/python/bridge/Cargo.toml', 'clients/typescript/bridge/Cargo.toml', 'clients/rust/perennial/Cargo.toml'} <= set(files)
    found = {file: places_that_turn_it_on(tomllib.loads((REPOSITORY / file).read_text(encoding='utf-8'))) for file in files}
    assert {file: places for file, places in found.items() if places} == {}


def test_the_workspace_keeps_the_features_of_dev_dependencies_apart() -> None:
    workspace = tomllib.loads((REPOSITORY / 'Cargo.toml').read_text(encoding='utf-8'))['workspace']
    assert workspace['resolver'] in ('2', '3')


@pytest.mark.parametrize('file', RELEASE_FILES)
def test_no_release_build_names_it_or_takes_every_feature(file: str) -> None:
    text = (REPOSITORY / file).read_text(encoding='utf-8')
    assert FEATURE not in text
    assert '--all-features' not in text


@pytest.mark.parametrize(
    ('manifest', 'found'),
    [
        ('[dependencies]\nlower = { version = "1", features = ["test-support"] }', ['dependencies: lower']),
        ('[target."cfg(unix)".build-dependencies]\nlower = { path = "x", features = ["test-support"] }', ['build-dependencies: lower']),
        ('[features]\ndefault = ["test-support"]', ['feature: default']),
        ('[features]\nweb = ["lower/test-support"]', ['feature: web']),
        ('[features]\ntest-support = ["lower/test-support"]\n[dev-dependencies]\nlower = { path = "x", features = ["test-support"] }', []),
    ],
)
def test_the_check_finds_each_way_to_turn_it_on(manifest: str, found: list[str]) -> None:
    assert places_that_turn_it_on(tomllib.loads(manifest)) == found
