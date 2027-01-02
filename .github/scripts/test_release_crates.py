"""The crates of a release: the set and the order from the manifests, and the jobs of release.yml that use them.

crates.io refuses a crate whose dependencies are not there yet, and an environment secret that a caller does not pass
is an empty text in the called workflow. Neither shows in a dry run, which publishes nothing.
"""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path
from typing import Any, Final

import pytest
import yaml

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
WORKFLOWS: Final[Path] = REPOSITORY / '.github' / 'workflows'
sys.path.insert(0, str(Path(__file__).parent))

import core_crates  # noqa: E402
import release_crates  # noqa: E402
from release_crates import Crate, Name, Need, NoAnswer, Refused  # noqa: E402

# The jobs that build and check the packages of every registry: the crates wait for all of them.
EVERY_BUILD: Final[frozenset[str]] = frozenset(
    {'build-crates', 'build-wheels', 'typescript-packages'}
)
VERSION: Final[str] = '1.2.3'


def jobs_of(workflow: str) -> dict[str, dict[str, Any]]:  # SAFETY: the jobs of a YAML document have values of many types
    return yaml.safe_load((WORKFLOWS / workflow).read_text(encoding='utf-8'))['jobs']


def package(name: str, *needs: tuple[str, str | None, str], publish: list[str] | None = None, version: str = VERSION) -> dict[str, Any]:  # SAFETY: as cargo metadata gives it
    return {
        'name': name, 'version': version, 'publish': publish, 'repository': 'https://github.com/owner/project',
        'dependencies': [{'name': needed, 'kind': kind, 'req': requirement} for needed, kind, requirement in needs],
    }


def crates(*packages: dict[str, Any]) -> dict[str, Crate]:  # SAFETY: as package
    read = release_crates.crates_of({'packages': list(packages)})
    assert isinstance(read, dict), read
    return read


LAYERS: Final[tuple[dict[str, Any], ...]] = (  # SAFETY: as package
    package('top', ('middle', None, f'^{VERSION}'), ('lower', 'dev', f'^{VERSION}'), ('tests', 'dev', '*'), ('serde', None, '^1')),
    package('middle', ('lower', None, f'^{VERSION}')),
    package('another'),
    package('lower'),
    package('tests', ('top', 'dev', '*'), publish=[]),
)


# --- The set and the order


def test_the_workspace_has_a_valid_order_with_every_crate_of_the_core_and_the_client() -> None:
    read = release_crates.read_workspace()
    assert isinstance(read, dict), read
    order = release_crates.order_of(read)
    assert isinstance(order, tuple), order
    assert release_crates.faults_of(order, read) == ()
    core = core_crates.read_core_crates(REPOSITORY)
    assert isinstance(core, tuple), core
    left_out = {crate.package for crate in core} - set(order)
    # Only the manifest of a crate leaves it out.
    folders = {crate.package: crate.folder for crate in core}
    for name in left_out:
        manifest = tomllib.loads((REPOSITORY / folders[name] / 'Cargo.toml').read_text(encoding='utf-8'))
        assert manifest['package']['publish'] is False, name
    assert {'perennial-core', 'perennial-engine'} <= set(order)


def test_a_crate_comes_after_each_crate_that_it_needs_and_one_with_publish_false_is_left_out() -> None:
    assert release_crates.order_of(crates(*LAYERS)) == ('another', 'lower', 'middle', 'top')


def test_a_dev_dependency_with_a_version_counts_and_one_with_only_a_path_does_not() -> None:
    [top] = [crate for name, crate in crates(*LAYERS).items() if name == 'top']
    assert top.needs == (Need('middle', f'^{VERSION}'), Need('lower', f'^{VERSION}'))


@pytest.mark.parametrize(
    ('packages', 'cause'),
    [
        ((package('top', ('hidden', None, f'^{VERSION}')), package('hidden', publish=[])), 'top needs hidden, which has publish = false'),
        ((package('top', ('lower', None, '^1.0.0')), package('lower')), 'top needs lower ^1.0.0, and this release has 1.2.3'),
        ((package('top', ('lower', None, '*')), package('lower')), 'top needs lower *, and this release has 1.2.3'),
        ((package('top'), package('lower', version='1.2.4')), 'the published crates have more than one version: 1.2.3, 1.2.4'),
        ((package('hidden', publish=[]),), 'the workspace has no published crate'),
    ],
)
def test_crates_that_no_user_could_install_are_refused(packages: tuple[dict[str, Any], ...], cause: str) -> None:  # SAFETY: as package
    assert release_crates.crates_of({'packages': list(packages)}) == Refused((cause,))


def test_crates_that_need_each_other_are_refused() -> None:
    circle = crates(package('a', ('b', None, f'^{VERSION}')), package('b', ('a', 'dev', f'^{VERSION}')), package('c'))
    assert release_crates.order_of(circle) == Refused(('these crates need each other: a, b',))


@pytest.mark.parametrize(
    ('order', 'fault'),
    [
        (('another', 'middle', 'lower', 'top'), 'middle stands before lower, which it needs'),
        (('another', 'lower', 'middle'), 'top is missing'),
        (('another', 'lower', 'lower', 'middle', 'top'), 'lower stands 2 times in the list'),
        (('another', 'lower', 'middle', 'top', 'tests'), 'tests is not a published crate of the workspace'),
    ],
)
def test_a_list_that_is_no_valid_order_is_refused(order: tuple[str, ...], fault: str) -> None:
    assert release_crates.faults_of(order, crates(*LAYERS)) == (fault,)


# --- The names on crates.io


@pytest.mark.parametrize(
    ('answer', 'state'),
    [
        (None, Name.FREE),
        ({'users': [{'login': 'somebody'}, {'login': 'Owner'}]}, Name.OURS),
        ({'users': [{'login': 'somebody'}]}, Name.TAKEN),
        (NoAnswer('no connection'), NoAnswer('no connection')),
        ({'errors': []}, NoAnswer('lower/owners: the answer has no list of users')),
    ],
)
def test_a_name_is_free_ours_or_taken(answer: dict[str, Any] | None | NoAnswer, state: Name | NoAnswer) -> None:  # SAFETY: a JSON document
    assert release_crates.state_of_name('lower', 'owner', lambda _path: answer) == state


def test_a_taken_name_and_a_new_crate_with_trusted_publishing_are_faults() -> None:
    faults = {(state, auth): release_crates.fault_of_name('lower', state, auth) is not None for state in Name for auth in ('trusted', 'token')}
    assert {case for case, fault in faults.items() if fault} == {(Name.TAKEN, 'trusted'), (Name.TAKEN, 'token'), (Name.FREE, 'trusted')}


# --- The jobs of release.yml


def test_the_crates_are_published_one_at_a_time_in_the_order_of_the_program() -> None:
    jobs = jobs_of('release.yml')
    assert jobs['metadata']['outputs']['crates'] == '${{ steps.crates.outputs.crates }}'
    [read] = [step for step in jobs['metadata']['steps'] if step.get('id') == 'crates']
    assert 'release_crates.py outputs' in read['run']
    assert jobs['publish-crates']['strategy'] == {
        'fail-fast': True, 'max-parallel': 1, 'matrix': {'crate': '${{ fromJSON(needs.metadata.outputs.crates) }}'},
    }
    [callers] = [[name for name, job in jobs.items() if job.get('uses') == './.github/workflows/publish-crate.yml']]
    assert callers == ['publish-crates']


def test_the_build_packages_the_same_list_after_the_check_of_its_order() -> None:
    [write] = [step for step in jobs_of('release.yml')['build-crates']['steps'] if 'cargo package' in step.get('run', '')]
    assert write['env'] == {'CRATES': '${{ needs.metadata.outputs.crates }}'}
    assert write['run'].index('release_crates.py check') < write['run'].index('cargo package')


def test_the_call_has_the_switch_the_builds_the_rights_and_the_secret() -> None:
    job = jobs_of('release.yml')['publish-crates']
    assert job['if'] == '${{ inputs.publish_crates }}'
    assert set(job['needs']) == {'metadata', 'tests', 'contract-check', *EVERY_BUILD}
    assert job['permissions'] == {'contents': 'read', 'id-token': 'write'}
    assert job['secrets'] == {'CARGO_REGISTRY_TOKEN': '${{ secrets.CARGO_REGISTRY_TOKEN }}'}
    assert job['with'] == {
        'crate': '${{ matrix.crate }}',
        'version': '${{ needs.metadata.outputs.version }}',
        'crates_auth': '${{ inputs.crates_auth }}',
    }


def test_the_called_job_runs_in_the_environment_of_the_trusted_publisher() -> None:
    [job] = jobs_of('publish-crate.yml').values()
    assert job['environment'] == {'name': 'crates-io'}
    assert job['permissions'] == {'contents': 'read', 'id-token': 'write'}
