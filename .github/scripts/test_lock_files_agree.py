"""Every Cargo.lock of the repository has the versions of the root one, so the crates share the build of a dependency.

A crate outside the root workspace has a lock file of its own. With another version of one package, cargo builds the core and
the client again for it. To repair a file: copy the packages of the root file into it, then run `cargo metadata` for its crate.

A lock file with `perennial-core` also has each crate of the repository that the core needs. Without one, a build with `--locked`
stops, and those builds run in the full suite only. The same repair adds the crate.
"""

from __future__ import annotations

import subprocess
import tomllib
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]


def _lock_files() -> list[Path]:
    """The lock files that git knows, without the root one: a build can leave others in the tree."""
    listed = subprocess.run(
        ['git', 'ls-files', '-z', '--', '*Cargo.lock'], cwd=REPOSITORY, capture_output=True, text=True, check=True
    )
    return [REPOSITORY / name for name in sorted(listed.stdout.split('\0')) if name and name != 'Cargo.lock']


def _versions(lock_file: Path) -> dict[str, set[str]]:
    """The versions of each package that comes from a registry."""
    found: dict[str, set[str]] = {}
    for package in tomllib.loads(lock_file.read_text(encoding='utf-8')).get('package', []):
        if 'source' in package:
            found.setdefault(package['name'], set()).add(package['version'])
    return found


def _path_crates_of(manifest: Path) -> set[str]:
    """The crates of the repository that the crate of `manifest` needs, direct or through another one, without itself."""
    found: set[str] = set()
    to_read = [manifest]
    while to_read:
        current = to_read.pop()
        needed = tomllib.loads(current.read_text(encoding='utf-8')).get('dependencies', {})
        for name, wanted in needed.items():
            if isinstance(wanted, dict) and 'path' in wanted and name not in found:
                found.add(name)
                to_read.append(current.parent / wanted['path'] / 'Cargo.toml')
    return found


def _crates_that_are_missing(lock_text: str, needed: set[str]) -> set[str]:
    """The crates of `needed` that a lock file with `perennial-core` does not have. A lock file without it needs none."""
    packages = {package['name'] for package in tomllib.loads(lock_text).get('package', []) if 'source' not in package}
    return needed - packages if 'perennial-core' in packages else set()


def test_there_are_lock_files_beside_the_root_one() -> None:
    assert len(_lock_files()) > 0


@pytest.mark.parametrize('lock_file', _lock_files(), ids=lambda path: str(path.parent.relative_to(REPOSITORY)))
def test_a_lock_file_has_the_versions_of_the_root_one(lock_file: Path) -> None:
    root = _versions(REPOSITORY / 'Cargo.lock')
    other = {
        name: sorted(versions - root[name])
        for name, versions in _versions(lock_file).items()
        if name in root and not versions <= root[name]
    }
    assert other == {}, f'{lock_file.relative_to(REPOSITORY)} has other versions than Cargo.lock'


@pytest.mark.parametrize('lock_file', _lock_files(), ids=lambda path: str(path.parent.relative_to(REPOSITORY)))
def test_a_lock_file_with_the_core_has_each_crate_that_the_core_needs(lock_file: Path) -> None:
    missing = _crates_that_are_missing(lock_file.read_text(encoding='utf-8'), _path_crates_of(REPOSITORY / 'core/Cargo.toml'))
    assert missing == set(), f'{lock_file.relative_to(REPOSITORY)} has perennial-core and not these crates'


def test_the_core_needs_crates_of_the_repository_and_a_lock_file_uses_the_core() -> None:
    assert 'perennial-core-derive' in _path_crates_of(REPOSITORY / 'core/Cargo.toml')
    assert any('name = "perennial-core"\n' in path.read_text(encoding='utf-8') for path in _lock_files())


@pytest.mark.parametrize(
    ('packages', 'missing'),
    [
        (('perennial-core', 'perennial-core-model'), {'perennial-core-db'}),
        (('perennial-core', 'perennial-core-model', 'perennial-core-db'), set()),
        (('another-crate',), set()),
    ],
    ids=['one is missing', 'all are there', 'no core'],
)
def test_a_missing_crate_of_the_core_is_named(packages: tuple[str, ...], missing: set[str]) -> None:
    text = ''.join(f'[[package]]\nname = "{name}"\nversion = "1.0.0"\n' for name in packages)
    assert _crates_that_are_missing(text, {'perennial-core-model', 'perennial-core-db'}) == missing
