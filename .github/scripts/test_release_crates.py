"""The crate jobs of release.yml: one call of publish-crate.yml for each packaged crate, in an order that crates.io accepts.

crates.io refuses a crate whose dependencies are not there yet, and an environment secret that a caller does not pass
is an empty text in the called workflow. Neither shows in a dry run, which publishes nothing.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any, Final

import yaml

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
WORKFLOWS: Final[Path] = REPOSITORY / '.github' / 'workflows'
PUBLISH_CRATE: Final[str] = './.github/workflows/publish-crate.yml'
# The jobs that build and check the packages of every registry: the first crate waits for all of them.
EVERY_BUILD: Final[frozenset[str]] = frozenset(
    {'build-crates', 'build-wheels', 'typescript-packages'}
)


def jobs_of(
    workflow: str,
) -> dict[
    str, dict[str, Any]
]:  # SAFETY: the jobs of a YAML document have values of many types
    return yaml.safe_load((WORKFLOWS / workflow).read_text(encoding='utf-8'))['jobs']


def crate_calls() -> list[tuple[str, dict[str, Any]]]:  # SAFETY: as jobs_of
    """The calls of publish-crate.yml with their job names, in the order of the file."""
    return [
        (name, job)
        for name, job in jobs_of('release.yml').items()
        if job.get('uses') == PUBLISH_CRATE
    ]


def published_crates() -> list[str]:
    return [job['with']['crate'] for _, job in crate_calls()]


def manifests() -> dict[
    str, dict[str, Any]
]:  # SAFETY: a TOML table has values of many types
    """The manifest of each workspace member, by its package name."""
    members = tomllib.loads((REPOSITORY / 'Cargo.toml').read_text(encoding='utf-8'))[
        'workspace'
    ]['members']
    read = [
        tomllib.loads((REPOSITORY / member / 'Cargo.toml').read_text(encoding='utf-8'))
        for member in members
    ]
    return {manifest['package']['name']: manifest for manifest in read}


def test_each_packaged_crate_has_one_call_in_the_same_order() -> None:
    commands = [
        step['run']
        for step in jobs_of('release.yml')['build-crates']['steps']
        if re.match(r'cargo (publish|package) ', step.get('run', ''))
    ]
    assert len(commands) == 2, commands
    for command in commands:
        assert re.findall(r' -p (\S+)', command) == published_crates(), command


def test_a_crate_comes_after_the_crates_that_it_needs() -> None:
    crates, by_name = published_crates(), manifests()
    for position, crate in enumerate(crates):
        needed = {
            table.get('package', name) if isinstance(table, dict) else name
            for kind in ('dependencies', 'build-dependencies')
            for name, table in by_name[crate].get(kind, {}).items()
        }
        assert needed & by_name.keys() <= set(crates[:position]), (
            f'{crate} needs {sorted(needed & by_name.keys())}'
        )


def test_each_call_waits_for_the_one_before_it() -> None:
    calls = crate_calls()
    assert set(calls[0][1]['needs']) == {'metadata', *EVERY_BUILD}
    for (before, _), (name, job) in zip(calls, calls[1:], strict=False):
        assert set(job['needs']) == {'metadata', before}, name


def test_each_call_has_the_switch_the_rights_and_the_secret() -> None:
    for name, job in crate_calls():
        assert job['if'] == '${{ inputs.publish_crates }}', name
        assert job['permissions'] == {'contents': 'read', 'id-token': 'write'}, name
        assert job['secrets'] == {
            'CARGO_REGISTRY_TOKEN': '${{ secrets.CARGO_REGISTRY_TOKEN }}'
        }, name
        assert job['with'] == {
            'crate': job['with']['crate'],
            'version': '${{ needs.metadata.outputs.version }}',
            'crates_auth': '${{ inputs.crates_auth }}',
        }, name


def test_the_called_job_runs_in_the_environment_of_the_trusted_publisher() -> None:
    [job] = jobs_of('publish-crate.yml').values()
    assert job['environment'] == {'name': 'crates-io'}
    assert job['permissions'] == {'contents': 'read', 'id-token': 'write'}
