"""Each landing job that has a PostgreSQL service sets it up before it runs the named tests.

A landing run can name every live scenario. A scenario needs more connections than the image allows, and its workers stop
themselves when their beats are not committed for some seconds, as when the commits wait for a slow disk of the runner.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Final

import pytest
import yaml

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
WORKFLOW: Final[Path] = REPOSITORY / '.github' / 'workflows' / 'tests.yml'
SETS_THE_SERVER_UP: Final[str] = '.github/scripts/prepare-test-server.sh'
# The variables of the scope job that hold named tests.
READS_NAMED_TESTS: Final[str] = 'needs.scope.outputs.'


def landing_jobs_with_a_server() -> dict[str, list[dict[str, Any]]]:
    """The steps of each landing job that has a PostgreSQL service."""
    jobs: dict[str, Any] = yaml.safe_load(WORKFLOW.read_text(encoding='utf-8'))['jobs']
    return {
        name: job['steps'] for name, job in jobs.items() if name.startswith('landing-') and 'postgres' in job.get('services', {})
    }


def test_there_are_landing_jobs_with_a_server() -> None:
    assert 'landing-python' in landing_jobs_with_a_server()


@pytest.mark.parametrize('job', sorted(landing_jobs_with_a_server()))
def test_a_landing_job_sets_its_server_up_before_the_named_tests(job: str) -> None:
    steps = landing_jobs_with_a_server()[job]
    set_up = [number for number, step in enumerate(steps) if SETS_THE_SERVER_UP in step.get('run', '')]
    named = [
        number
        for number, step in enumerate(steps)
        if 'PERENNIAL_TEST_DATABASE_URL' in step.get('env', {}) and READS_NAMED_TESTS in str(step['env'])
    ]
    assert len(set_up) == 1, f'{job}: no step runs {SETS_THE_SERVER_UP}'
    assert named, f'{job}: no step runs named tests on the server'
    assert set_up[0] < named[0], f'{job}: the named tests run before the server is set up'
