"""The scopes of tests.yml: a pre-proof runs a part of the jobs, a landing run each of them."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOW = Path(__file__).resolve().parents[1] / 'workflows' / 'tests.yml'
CONDITION = re.compile(r"^contains\('([a-z ]+)', inputs\.scope \|\| 'full'\)(?: && .+)?$")
LANDING = frozenset({'rust-fmt', 'rust-lint', 'contract-check', 'generated-files'})
COMPILE = frozenset({'rust-fmt', 'rust-lint', 'outside-crates', 'core-tests-build'})
JOBS_OF_SCOPE = {
    'landing': LANDING,
    'compile': COMPILE,
    'core': COMPILE | {'core-tests'},
    'clients': COMPILE | {'python-wheel', 'unit', 'python-integration', 'typescript-addon', 'typescript', 'rust'},
}

document: dict[Any, Any] = yaml.safe_load(WORKFLOW.read_text(encoding='utf-8'))
# YAML 1.1 reads the key `on` as true.
SCOPE_INPUT: dict[str, Any] = document[True]['workflow_dispatch']['inputs']['scope']
# The job `scope` names the scope of the run, so it runs in each one. The writers change files and check nothing, so they
# have a scope of their own and are in no other.
WRITERS = 'write-generated-files'
# The jobs that only a landing run has. They take the tests that its caller names.
LANDING_ONLY = {name: job for name, job in document['jobs'].items() if name.startswith('landing-')}
JOBS: dict[str, dict[str, Any]] = {
    name: job for name, job in document['jobs'].items() if name not in ('scope', WRITERS) and name not in LANDING_ONLY
}


def scopes_of(job: str) -> frozenset[str]:
    found = CONDITION.match(JOBS[job].get('if', ''))
    assert found is not None, f'the job {job} names no scopes: {JOBS[job].get("if")!r}'
    return frozenset(found[1].split())


@pytest.mark.parametrize('job', JOBS)
def test_each_job_runs_in_the_full_scope_and_with_the_jobs_that_it_needs(job: str) -> None:
    scopes = scopes_of(job)
    assert 'full' in scopes
    needs = JOBS[job].get('needs', [])
    for needed in {needs} if isinstance(needs, str) else set(needs):
        assert needed == 'scope' or scopes <= scopes_of(needed), f'{job} runs in a scope without {needed}'


@pytest.mark.parametrize('scope', JOBS_OF_SCOPE)
def test_a_scope_has_its_jobs(scope: str) -> None:
    assert {job for job in JOBS if scope in scopes_of(job)} == JOBS_OF_SCOPE[scope]


def test_the_input_offers_the_scopes_and_full_is_the_default() -> None:
    assert SCOPE_INPUT['default'] == 'full'
    assert SCOPE_INPUT['options'] == ['full', *JOBS_OF_SCOPE, 'writers']
    # `contains` compares texts: a name inside another one would start its jobs too.
    assert not any(one in other for one in SCOPE_INPUT['options'] for other in SCOPE_INPUT['options'] if one != other)


def test_the_jobs_of_a_landing_run_are_in_no_other_scope() -> None:
    assert len(LANDING_ONLY) == 5
    for name, job in LANDING_ONLY.items():
        assert job['if'].startswith("inputs.scope == 'landing' && "), name
        assert job['needs'] == 'scope', name


def test_a_landing_run_of_rust_code_runs_every_file_of_the_core_tests() -> None:
    # landing_plan.py refuses the name of such a file, because this step runs them all.
    steps = LANDING_ONLY['landing-core-tests']['steps']
    all_files = [step for step in steps if '-p horsies-core' in step.get('run', '') and "--test '*'" in step['run']]
    assert len(all_files) == 1
    assert all_files[0]['if'] == "needs.scope.outputs.run_rust == 'true'"


def test_the_writers_run_only_in_their_scope_and_beside_no_check() -> None:
    assert document['jobs'][WRITERS]['if'] == "inputs.scope == 'writers'"
    assert not any('writers' in scopes_of(job) for job in JOBS)


def test_only_a_run_that_is_started_by_hand_has_a_scope() -> None:
    assert 'scope' not in document[True]['workflow_call']['inputs']
