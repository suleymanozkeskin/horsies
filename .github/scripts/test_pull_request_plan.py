"""The jobs of tests.yml that a pull request runs: only those that read the website, when nothing else changes."""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

SCRIPT = Path(__file__).with_name('pull_request_plan.py')
sys.path.insert(0, str(SCRIPT.parent))
spec = importlib.util.spec_from_file_location('pull_request_plan', SCRIPT)
assert spec is not None and spec.loader is not None
plan = importlib.util.module_from_spec(spec)
sys.modules['pull_request_plan'] = plan
spec.loader.exec_module(plan)

REPOSITORY = SCRIPT.parents[2]
JOBS: dict[str, dict[str, Any]] = yaml.safe_load((REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8'))['jobs']
GATE = re.compile(r"needs\.scope\.outputs\.(\w+) == 'true'")
Group = plan.JobGroup
EVERY = frozenset(Group)

PAGE = 'website/src/content/docs/operations/deployment-topology.md'
PYTHON_PAGE = 'website/src/content/docs/tasks/retry-policy.md'
RUST_PAGE = 'website/src/content/docs/rust/tasks/errors.md'
TYPESCRIPT_PAGE = 'website/src/content/docs/typescript/configuration/app-config.md'
TYPESCRIPT_ERRORS = 'website/src/content/docs/typescript/tasks/errors.md'
GENERATED_LISTS = ['website/public/llms.txt', 'website/public/rust/llms.txt', 'website/public/typescript/llms.txt']
# They have no path rule: contract-check runs for every change, and rust-fmt takes less than a minute.
ALWAYS = {'scope', 'contract-check', 'rust-fmt'}
DOCS = {'python-wheel', 'unit'}


def jobs_of(groups: frozenset[Any]) -> set[str]:
    """The jobs of a full run that start with these groups, by the conditions of tests.yml."""
    outputs = {**plan.outputs_of(groups), 'run_webui': plan.outputs_of(groups)['run_python']}
    return {
        name
        for name, job in JOBS.items()
        if "inputs.scope == '" not in job.get('if', '') and all(outputs[gate] == 'true' for gate in GATE.findall(job.get('if', '')))
    }


@pytest.mark.parametrize(
    ('paths', 'more'),
    [
        ([PAGE, *GENERATED_LISTS], set[str]()),
        ([PYTHON_PAGE], set[str]()),
        (['website/astro.config.mjs', 'website/src/styles/custom.css'], set[str]()),
        ([PAGE, RUST_PAGE], {'outside-crates'}),
        ([TYPESCRIPT_PAGE], {'typescript-addon', 'typescript'}),
        ([TYPESCRIPT_ERRORS], {'typescript-addon', 'typescript', 'generated-files'}),
        (['website/scripts/llms-txt.mjs'], {'generated-files'}),
        ([RUST_PAGE, TYPESCRIPT_PAGE], {'outside-crates', 'typescript-addon', 'typescript'}),
    ],
)
def test_a_change_of_the_website_runs_only_the_jobs_that_read_it(paths: list[str], more: set[str]) -> None:
    assert jobs_of(plan.groups_of(paths)) == ALWAYS | DOCS | more


@pytest.mark.parametrize(
    'path',
    ['README.md', 'CHANGELOG.md', 'clients/python/perennial/_app.py', '.github/workflows/deploy-docs.yml', 'website.md', 'a_new_folder/x'],
)
def test_one_path_outside_the_website_runs_every_job_but_the_typescript_ones(path: str) -> None:
    assert plan.groups_of([PAGE, path]) == EVERY - plan.TYPESCRIPT_GROUPS


@pytest.mark.parametrize('path', ['core/src/lib.rs', 'clients/typescript/package.json', '.github/workflows/tests.yml', TYPESCRIPT_PAGE])
def test_a_path_that_the_typescript_jobs_read_runs_every_job(path: str) -> None:
    assert plan.groups_of(['README.md', path]) == EVERY


def test_no_changed_path_runs_every_job() -> None:
    assert plan.groups_of([]) == EVERY


def test_unit_runs_for_every_pull_request() -> None:
    # main requires it, and GitHub counts a skipped job as passed.
    for paths in ([], [PAGE], [RUST_PAGE], ['website/public/llms.txt'], ['README.md'], ['core/src/lib.rs']):
        assert 'unit' in jobs_of(plan.groups_of(paths)), paths


def test_each_group_starts_a_job_and_each_job_waits_for_a_known_output() -> None:
    gates = {gate for job in JOBS.values() for gate in GATE.findall(job.get('if', ''))}
    of_landing_runs = {'run_webui', 'run_fault_harness', 'landing_python', 'landing_typescript'}
    assert gates - of_landing_runs == {group.value for group in Group}
    assert {group.value for group in Group} <= set(JOBS['scope']['outputs'])


def test_a_job_never_runs_without_the_jobs_that_it_needs() -> None:
    # GitHub skips a job whose needed job was skipped, and a skipped `unit` would count as passed.
    for paths in ([PAGE], [RUST_PAGE], [TYPESCRIPT_PAGE], [TYPESCRIPT_ERRORS], ['website/scripts/x.mjs'], ['README.md'], ['core/src/lib.rs']):
        running = jobs_of(plan.groups_of(paths))
        for name in running:
            needs = JOBS[name].get('needs', [])
            assert ({needs} if isinstance(needs, str) else set(needs)) <= running, f'{name} for {paths}'


def test_each_part_of_the_website_that_a_group_reads_exists() -> None:
    for path in {path for paths in plan.WEBSITE_READERS.values() for path in paths} | {PAGE, PYTHON_PAGE, RUST_PAGE, TYPESCRIPT_PAGE, *GENERATED_LISTS}:
        assert (REPOSITORY / path).exists(), path


def run_plan(repository: Path, output: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, '-I', str(repository / '.github/scripts/pull_request_plan.py'), *arguments],
        capture_output=True, text=True, check=False, env={**os.environ, 'GITHUB_OUTPUT': str(output)},
    )


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    """A repository with the scripts of the plan and one page, and a second commit that changes only the page."""
    root = tmp_path / 'repository'
    scripts = root / '.github/scripts'
    scripts.mkdir(parents=True)
    for name in ('pull_request_plan.py', 'landing_plan.py', 'core_crates.py', 'rust_test_names.py'):
        (scripts / name).write_text((SCRIPT.parent / name).read_text(encoding='utf-8'), encoding='utf-8')
    page = root / PAGE
    page.parent.mkdir(parents=True)
    git = ['git', '-C', str(root), '-c', 'user.name=test', '-c', 'user.email=test@example.com', '-c', 'commit.gpgsign=false']
    subprocess.run(['git', 'init', '-q', str(root)], check=True)
    for text in ('one', 'two'):
        page.write_text(text, encoding='utf-8')
        subprocess.run([*git, 'add', '-A'], check=True)
        subprocess.run([*git, 'commit', '-q', '-m', text], check=True)
    return root


def test_the_program_compares_with_the_base_and_writes_each_output(repository: Path, tmp_path: Path) -> None:
    output = tmp_path / 'output'
    planned = run_plan(repository, output, '--event', 'pull_request', '--base', 'HEAD~1')
    assert (planned.returncode, planned.stderr) == (0, '')
    assert dict(line.split('=') for line in output.read_text().splitlines()) == plan.outputs_of(frozenset({Group.PYTHON_UNIT}))


@pytest.mark.parametrize('event', ['push', 'merge_group', 'workflow_dispatch', 'workflow_call'])
def test_every_other_event_runs_every_job(repository: Path, tmp_path: Path, event: str) -> None:
    output = tmp_path / 'output'
    assert run_plan(repository, output, '--event', event, '--base', '').returncode == 0
    assert dict(line.split('=') for line in output.read_text().splitlines()) == plan.outputs_of(EVERY)


@pytest.mark.parametrize('base', ['', 'no-such-commit'])
def test_a_pull_request_without_a_known_base_is_refused(repository: Path, tmp_path: Path, base: str) -> None:
    output = tmp_path / 'output'
    refused = run_plan(repository, output, '--event', 'pull_request', '--base', base)
    assert refused.returncode == plan.EXIT_REFUSED
    assert '::error::' in refused.stderr
    assert not output.exists()
