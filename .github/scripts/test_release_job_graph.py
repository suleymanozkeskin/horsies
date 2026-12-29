"""The job graph of release.yml: what each publish job waits for, and what the builds do not wait for."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Final

import pytest
import yaml

WORKFLOW: Final[Path] = (
    Path(__file__).resolve().parents[1] / 'workflows' / 'release.yml'
)
# SAFETY: the jobs of a YAML document have values of many types
JOBS: Final[dict[str, dict[str, Any]]] = yaml.safe_load(
    WORKFLOW.read_text(encoding='utf-8')
)['jobs']
PUBLISH_JOBS: Final[list[str]] = [name for name in JOBS if name.startswith('publish')]
# The checks of the release commit and the builds of each registry.
BEFORE_A_PUBLISH: Final[frozenset[str]] = frozenset(
    {
        'tests',
        'contract-check',
        'build-sdist',
        'build-wheels',
        'build-crates',
        'typescript-packages',
    }
)


def waits_for(job: str) -> set[str]:
    """Each job that `job` needs, directly or through another one."""
    needs = JOBS[job].get('needs', [])
    direct = {needs} if isinstance(needs, str) else set(needs)
    return direct.union(*(waits_for(name) for name in direct))


def test_the_publish_jobs_are_the_known_ones() -> None:
    assert {
        'publish',
        'publish-perennial-core-derive',
        'publish-perennial',
        'publish-npm',
    } <= set(PUBLISH_JOBS)


@pytest.mark.parametrize('job', PUBLISH_JOBS)
def test_a_publish_job_waits_for_every_check_and_every_build(job: str) -> None:
    assert waits_for(job) >= BEFORE_A_PUBLISH


@pytest.mark.parametrize('job', ['build-wheels', 'typescript-packages'])
def test_the_jobs_with_a_macos_runner_do_not_wait_for_the_tests(job: str) -> None:
    assert not waits_for(job) & {'tests', 'contract-check'}
