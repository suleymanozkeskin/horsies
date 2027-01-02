"""The scopes of tests.yml: a pre-proof runs a part of the jobs, a landing run each of them."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml

WORKFLOW = Path(__file__).resolve().parents[1] / 'workflows' / 'tests.yml'
CONDITION = re.compile(r"^contains\('([a-z ]+)', inputs\.scope \|\| 'full'\)(?: && .+)?$")
LANDING = frozenset({'rust-fmt', 'rust-lint', 'contract-check', 'generated-files', 'webui'})
# What the jobs `unit` and `typescript` held before: the checks of the texts and the tests of the scripts.
TEXTS = frozenset({'texts', 'ci-scripts', 'typescript-pages'})
COMPILE = frozenset({'rust-fmt', 'rust-lint', 'outside-crates', 'core-tests-build'})
JOBS_OF_SCOPE = {
    'landing': LANDING,
    'compile': COMPILE,
    'core': COMPILE | {'core-tests'},
    'clients': COMPILE | {'python-wheel', 'unit', 'python-integration', 'typescript-addon', 'typescript', 'rust'} | TEXTS,
    'rehearsal': frozenset({
        'contract-check', 'core-tests-build', 'core-tests', 'python-wheel', 'python-integration', 'rust', 'typescript', 'typescript-addon',
        'typescript-e2e', 'unit',
    }) | TEXTS,
}

document: dict[Any, Any] = yaml.safe_load(WORKFLOW.read_text(encoding='utf-8'))
FULL_SUITE: dict[Any, Any] = yaml.safe_load((WORKFLOW.parent / 'tests-full.yml').read_text(encoding='utf-8'))
SCOPE_OF_A_CALL = 'full, or rehearsal for the part that a fast rehearsal runs'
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
    assert len(LANDING_ONLY) == 7
    for name, job in LANDING_ONLY.items():
        assert job['if'].startswith("inputs.scope == 'landing' && "), name
        assert job['needs'] == 'scope', name


def test_a_landing_run_skips_only_the_scans_that_need_a_server() -> None:
    # landing_plan.py refuses the name of a file of core/tests/, because this step runs them.
    (step,) = [step for step in JOBS['generated-files']['steps'] if '--test store_scans' in step.get('run', '')]
    assert 'cargo test --locked -p perennial-core-source-scans --test source_scans\n' in step['run']
    skipped = re.findall(r'--skip (\S+)', step['run'])
    # A name that matches nothing skips nothing, so each of them must be in the sources.
    for name in skipped:
        module, _, test = name.partition('::')
        source = (WORKFLOW.parents[2] / 'core' / 'tests' / f'{module}.rs').read_text(encoding='utf-8')
        assert re.search(r'\binstalled_database::', source), f'{name} needs no server'
        assert not test or f'async fn {test}(' in source, f'{name} is in no source'
    assert {name.partition('::')[0] for name in skipped} == {'built_ins_by_schema', 'end_writers_of_the_server'}


def test_a_full_run_has_each_program_of_the_tests_folder_of_the_core() -> None:
    manifests = [WORKFLOW.parents[2] / 'core' / folder / 'Cargo.toml' for folder in ('', 'source-scans', 'store-scans')]
    programs = {test['name'] for manifest in manifests for test in tomllib.loads(manifest.read_text(encoding='utf-8'))['test']}
    assert programs == {'core_integration', 'source_scans', 'store_scans'}
    (step,) = [step for step in JOBS['rust']['steps'] if step.get('name') == 'Test the core from outside its library']
    assert "-p perennial-core --features web,metrics-endpoint --test '*'" in step['run']
    assert all(f'--test {program}' in step['run'] for program in programs - {'core_integration'})


def test_the_writers_run_only_in_their_scope_and_beside_no_check() -> None:
    assert document['jobs'][WRITERS]['if'] == "inputs.scope == 'writers'"
    assert not any('writers' in scopes_of(job) for job in JOBS)


def test_the_caller_names_the_scope_and_the_release_gets_every_job() -> None:
    assert document[True]['workflow_call']['inputs']['scope'] == {
        'description': SCOPE_OF_A_CALL, 'required': True, 'type': 'string',
    }
    # A release calls the full suite with no input, so `fast` is empty there.
    assert FULL_SUITE[True]['workflow_call'] is None
    assert FULL_SUITE[True]['workflow_dispatch']['inputs']['fast']['default'] is False
    called = FULL_SUITE['jobs']['tests']['with']
    assert called['scope'] == "${{ inputs.fast && 'rehearsal' || 'full' }}"
    assert called['postgres_majors'] == """${{ inputs.fast && '["18"]' || '["16", "17", "18"]' }}"""


def test_a_red_native_test_does_not_hide_the_jobs_that_need_only_the_addon() -> None:
    addon = JOBS['typescript-addon']
    (upload,) = [step for step in addon['steps'] if step.get('id') == 'upload']
    assert upload['with']['name'] == 'typescript-dev-addon'
    assert addon['outputs'] == {'built': "${{ steps.upload.outputs.artifact-id != '' }}"}
    for name in ('typescript', 'typescript-e2e'):
        # Without a status function in its condition, a job is skipped after a red job that it needs.
        assert JOBS[name]['if'].endswith(" && !cancelled() && needs.typescript-addon.outputs.built == 'true'"), name


def test_a_fast_rehearsal_has_its_jobs_and_the_jobs_that_they_need() -> None:
    fast = {name for name, job in FULL_SUITE['jobs'].items() if 'if' not in job}
    # rust-serverless-tests: no other fast job runs the tests inside the crate of the Python bridge.
    assert fast == {'wheel', 'tests', 'count-tests', 'python-scenarios', 'rust-serverless-tests', 'typescript-addon', 'typescript-live'}
    for name, job in FULL_SUITE['jobs'].items():
        assert job.get('if', '${{ !inputs.fast }}') == '${{ !inputs.fast }}', name
        needs = job.get('needs', [])
        assert name not in fast or ({needs} if isinstance(needs, str) else set(needs)) <= fast, name


def runs_in(arguments: str, test: str) -> bool:
    """Whether a Rust test program with these arguments runs `test`: one filter or none, and no `--skip`, is in its name."""
    words = arguments.split()
    skips = [after for word, after in zip(words, words[1:]) if word == '--skip']
    filters = [word for before, word in zip(['', *words], words) if '--skip' not in (before, word)]
    return (not filters or any(name in test for name in filters)) and not any(name in test for name in skips)


@pytest.mark.parametrize(
    ('test', 'part'),
    [
        ('sql_tests::v57::races::explore::pairs::command_lock_order::recorded_end_request::a', 'race walks of a recorded end request'),
        ('sql_tests::v57::races::explore::pairs::command_lock_order::recorded_cancel_and_signal::a', 'race walks of a recorded cancel'),
        ('sql_tests::v57::races::explore::pairs::end_reap::a', 'the other race walks'),
        ('sql_tests::v57::races::suspend::a', 'broker and SQL'),
        ('worker::site_walk::a_function_with_every_call', 'walk of every call'),
        ('worker::site_walk::a_refused_statement', 'walks of refusals'),
        ('worker::site_walk::a', 'the other walks'),
        ('worker::relay::a', 'worker'),
        ('workflow_engine::worker::a', 'worker'),
        ('workflow_engine::steps::a', 'workflow engine'),
        ('broker::claims::a', 'broker and SQL'),
        ('codec::a', 'the other modules'),
    ],
)
def test_a_core_test_runs_in_one_part(test: str, part: str) -> None:
    parts = JOBS['core-tests']['strategy']['matrix']['part']
    assert [entry['name'] for entry in parts if runs_in(entry['tests'], test)] == [part]
