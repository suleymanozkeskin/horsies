"""Every Cargo.lock of the repository has the versions of the root one, so the crates share the build of a dependency.

A crate outside the root workspace has a lock file of its own. With another version of one package, cargo builds the core and
the client again for it. To repair a file: copy the packages of the root file into it, then run `cargo metadata` for its crate.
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
