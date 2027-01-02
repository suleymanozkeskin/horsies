"""The code of the harness that runs in a container reads source files of the core. The compose files mount them there."""

from __future__ import annotations

import re
from pathlib import Path, PurePosixPath

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = PurePosixPath('/workspace')
# A path of a source file of the core, in a text of its own. The unit tests run on the host and are left out.
CORE_FILE = re.compile(r"""['"](core/[\w/]+\.(?:rs|sql))['"]""")


def files_read_in_a_container() -> set[str]:
    return {
        name
        for tier in ('tier1', 'tier2')
        for folder in ('app', 'harness', 'tests')
        for path in (REPO_ROOT / 'faults' / tier / folder).rglob('*.py')
        for name in CORE_FILE.findall(path.read_text(encoding='utf-8'))
    }


def mounts_of_the_core(volumes: list[str], compose_folder: Path) -> list[tuple[Path, PurePosixPath]]:
    """The folder on the host and the folder in the container of each volume from core/."""
    found: list[tuple[Path, PurePosixPath]] = []
    for volume in volumes:
        host, container, *_mode = volume.split(':')
        folder = (compose_folder / host).resolve()
        if host.startswith('.') and folder.is_relative_to(REPO_ROOT / 'core'):
            found.append((folder, PurePosixPath(container)))
    return found


def files_that_are_missing(mounts: list[tuple[Path, PurePosixPath]], names: set[str]) -> set[str]:
    """The files of `names` that no mount puts at `/workspace/<name>`."""
    return {
        name
        for name in names
        if not any(
            (WORKSPACE / name).is_relative_to(container)
            and (folder / (WORKSPACE / name).relative_to(container)).resolve() == (REPO_ROOT / name).resolve()
            for folder, container in mounts
        )
    }


@pytest.mark.parametrize('tier', ['tier1', 'tier2'])
def test_a_container_with_the_core_has_each_file_that_the_harness_reads(tier: str) -> None:
    compose = REPO_ROOT / 'faults' / tier / 'compose.yaml'
    services = yaml.safe_load(compose.read_text(encoding='utf-8'))['services']
    mounted = {
        name: mounts
        for name, service in services.items()
        if (mounts := mounts_of_the_core(service.get('volumes', []), compose.parent))
    }
    names = files_read_in_a_container()
    assert names, 'the harness reads no file of the core: this test proves nothing'
    assert mounted, f'no service of {compose.name} has the core'
    assert all((REPO_ROOT / name).is_file() for name in names)
    assert {name: missing for name, mounts in mounted.items() if (missing := files_that_are_missing(mounts, names))} == {}


def test_a_mount_of_one_crate_does_not_have_the_file_of_another_one() -> None:
    mounts = [(REPO_ROOT / 'core/src', WORKSPACE / 'core/src')]
    assert files_that_are_missing(mounts, {'core/worker/src/worker/held_ends.rs', 'core/src/lib.rs'}) == {'core/worker/src/worker/held_ends.rs'}
