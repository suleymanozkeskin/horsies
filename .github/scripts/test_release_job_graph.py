"""The job graph of release.yml: what each publish job waits for, and what the builds do not wait for."""

from __future__ import annotations

import re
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


# The verdicts on the release commit.
VERDICTS: Final[frozenset[str]] = frozenset({'tests', 'contract-check'})
# With one of these in its `if`, a job can start after a red or a skipped job.
STATUS_FUNCTION: Final[re.Pattern[str]] = re.compile(r'\b(always|cancelled|failure|success)\s*\(')


def needs_of(job: str) -> set[str]:
    """The jobs in the `needs` of `job` itself."""
    needs = JOBS[job].get('needs', [])
    return {needs} if isinstance(needs, str) else set(needs)


def waits_for(job: str) -> set[str]:
    """Each job that `job` needs, directly or through another one."""
    direct = needs_of(job)
    return direct.union(*(waits_for(name) for name in direct))


def can_start(job: str, results: dict[str, str]) -> bool:
    """Whether GitHub starts `job` when its input asks for the publish and each job ended as in `results` (success without an
    entry). An `if` without a status function has `success()` before it: each job in `needs` must have succeeded."""
    assert STATUS_FUNCTION.search(str(JOBS[job].get('if', ''))) is None
    return all(results.get(name, 'success') == 'success' for name in needs_of(job))


def test_the_publish_jobs_are_the_known_ones() -> None:
    assert {
        'publish',
        'publish-crates',
        'publish-npm',
    } <= set(PUBLISH_JOBS)


@pytest.mark.parametrize('job', PUBLISH_JOBS)
def test_a_publish_job_waits_for_every_check_and_every_build(job: str) -> None:
    assert waits_for(job) >= BEFORE_A_PUBLISH


@pytest.mark.parametrize('job', PUBLISH_JOBS)
@pytest.mark.parametrize('verdict', sorted(VERDICTS))
@pytest.mark.parametrize('result', ['failure', 'skipped', 'cancelled'])
def test_no_publish_job_starts_after_a_check_that_did_not_succeed(
    job: str, verdict: str, result: str
) -> None:
    assert can_start(job, {})
    assert not can_start(job, {verdict: result})


@pytest.mark.parametrize('job', PUBLISH_JOBS)
def test_a_publish_job_runs_only_when_its_own_input_asks_for_it(job: str) -> None:
    assert re.fullmatch(r'\$\{\{ inputs\.publish_\w+ \}\}', JOBS[job]['if'])


@pytest.mark.parametrize('job', ['build-wheels', 'typescript-packages'])
def test_the_jobs_with_a_macos_runner_do_not_wait_for_the_tests(job: str) -> None:
    assert not waits_for(job) & VERDICTS


def test_the_check_of_the_crates_does_not_wait_for_the_tests() -> None:
    assert not waits_for('build-crates') & VERDICTS
