"""A step that pipes a command into `tee` fails when the command fails.

GitHub runs a step with no `shell` as `bash -e`, without pipefail: the status of the step is then the one of `tee`, which
does not fail with the command before it.
"""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pytest
import yaml

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
WORKFLOWS: Final[Path] = REPOSITORY / '.github' / 'workflows'
INTO_TEE: Final[re.Pattern[str]] = re.compile(r'\|\s*tee\b')
SETS_PIPEFAIL: Final[re.Pattern[str]] = re.compile(r'^\s*set -[a-z]*o pipefail\b', re.MULTILINE)
# The command of GitHub for a step with no shell, and with `shell: bash`.
WITH_NO_SHELL: Final[tuple[str, ...]] = ('bash', '-e')
WITH_BASH: Final[tuple[str, ...]] = ('bash', '--noprofile', '--norc', '-eo', 'pipefail')


@dataclass(frozen=True, slots=True)
class Step:
    place: str
    script: str
    shell: str | None


def steps_of(workflow: Path) -> list[Step]:
    """Each step with a script, with the shell that it names or takes from its job or its workflow."""
    document: dict[Any, Any] = yaml.safe_load(workflow.read_text(encoding='utf-8'))
    found: list[Step] = []
    for job_name, job in document['jobs'].items():
        for number, step in enumerate(job.get('steps', []), start=1):
            if 'run' not in step:
                continue
            shells = (
                step.get('shell'),
                job.get('defaults', {}).get('run', {}).get('shell'),
                document.get('defaults', {}).get('run', {}).get('shell'),
            )
            shell = next((one for one in shells if one is not None), None)
            place = f'{workflow.name}: {job_name}: {step.get("name", f"step {number}")}'
            found.append(Step(place=place, script=step['run'], shell=shell))
    return found


def fails_through_a_pipe(step: Step) -> bool:
    return step.shell == 'bash' or 'pipefail' in (step.shell or '') or SETS_PIPEFAIL.search(step.script) is not None


INTO_TEE_STEPS: Final[list[Step]] = [
    step for workflow in sorted(WORKFLOWS.glob('*.yml')) for step in steps_of(workflow) if INTO_TEE.search(step.script)
]


def test_the_workflows_have_steps_that_pipe_into_tee() -> None:
    assert INTO_TEE_STEPS, 'the search finds no step, so the next test would check nothing'


@pytest.mark.parametrize('step', INTO_TEE_STEPS, ids=lambda step: step.place)
def test_a_step_that_pipes_into_tee_has_pipefail(step: Step) -> None:
    assert fails_through_a_pipe(step), f'{step.place}: a failed command before `| tee` does not fail the step; add `shell: bash`'


def test_a_refused_test_name_ends_the_step_that_plans_a_landing_run(tmp_path: Path) -> None:
    planning = [step for step in steps_of(WORKFLOWS / 'tests.yml') if 'landing_plan.py --base' in step.script]
    assert len(planning) == 1, [step.place for step in planning]
    step = planning[0]
    command = WITH_BASH if step.shell == 'bash' else WITH_NO_SHELL
    script = tmp_path / 'step.sh'
    script.write_text(step.script, encoding='utf-8')
    environment = {
        **os.environ,
        'BASE': 'program/durable-execution',
        'TESTS': 'core/tests/',
        'GITHUB_STEP_SUMMARY': str(tmp_path / 'summary.md'),
        'GITHUB_OUTPUT': str(tmp_path / 'output'),
    }
    ended = subprocess.run([*command, str(script)], cwd=REPOSITORY, env=environment, capture_output=True, text=True, check=False)
    assert 'core/tests/: it is no test name' in ended.stdout + ended.stderr
    assert ended.returncode != 0, 'the plan was refused, and the step goes on'
