"""The plan of a landing run: which checks the changed paths need, and which tests a name stands for."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).with_name('landing_plan.py')
spec = importlib.util.spec_from_file_location('landing_plan', SCRIPT)
assert spec is not None and spec.loader is not None
landing_plan = importlib.util.module_from_spec(spec)
sys.modules['landing_plan'] = landing_plan
spec.loader.exec_module(landing_plan)

REPOSITORY = landing_plan.REPOSITORY


@pytest.mark.parametrize(
    ('paths', 'checks'),
    [
        (['core/src/lib.rs'], {'rust', 'generated'}),
        (['clients/python/horsies/_app.py'], {'python', 'generated'}),
        (['clients/python/bridge/src/lib.rs'], {'rust', 'python', 'generated'}),
        (['clients/typescript/horsies/src/index.ts'], {'typescript', 'generated'}),
        (['CHANGELOG.md', 'website/src/content/docs/changelog.md'], {'generated'}),
        (['ci/quarantine.toml', 'README.md'], set[str]()),
        (['webui/src/lib/http.ts'], {'webui', 'rust'}),
        (['webui/package.json'], {'webui'}),
        (['core/webui-dist/index.html'], {'webui', 'rust', 'generated'}),
        (['a_new_folder/x'], {'rust', 'generated', 'python', 'typescript', 'webui'}),
        (['.github/workflows/tests.yml'], {'rust', 'generated', 'python', 'typescript', 'webui'}),
    ],
)
def test_the_changed_paths_choose_the_checks(paths: list[str], checks: set[str]) -> None:
    assert set(landing_plan.checks_of(paths)) == checks


def test_each_folder_of_the_repository_is_known() -> None:
    listed = subprocess.run(['git', 'ls-files'], cwd=REPOSITORY, capture_output=True, text=True, check=True).stdout.split('\n')
    known = [*landing_plan.READ_BY_NO_CHECK, *(pattern for patterns in landing_plan.CHECKS.values() for pattern in patterns)]
    unknown = {path.split('/')[0] for path in listed if path and not any(landing_plan.covers(pattern, path) for pattern in known)}
    # A change of these starts every check. A new entry here is a decision: give it a check, or let it start all.
    assert unknown <= {'.gitattributes', '.github', '.gitignore', 'LICENSE'}


def test_each_name_goes_to_its_runner() -> None:
    names = [
        'workflow_engine::signals',
        'horsies::compile::tests',
        'clients/rust/horsies/tests/statement_log.rs',
        'clients/python/tests/unit/test_codec.py::test_a',
        'clients/typescript/tests/integration/lost_call_parse.test.ts',
    ]
    assert landing_plan.named_tests(names, REPOSITORY) == landing_plan.NamedTests(
        core=('workflow_engine::signals',),
        rust_client_filters=('compile::tests',),
        rust_client_files=('statement_log',),
        python=('clients/python/tests/unit/test_codec.py::test_a',),
        typescript=('tests/integration/lost_call_parse.test.ts',),
    )


@pytest.mark.parametrize(
    'names',
    [
        [],
        ['none', 'workflow_engine::'],
        ['clients/python/tests/unit/test_that_does_not_exist.py'],
        ['tests/unit/test_codec.py'],
        ['clients/rust/tests/e2e/tests/dur_01_orders.rs'],
        ['core::tests;echo'],
        ['$(true)'],
        ['--skip'],
    ],
)
def test_a_name_that_starts_nothing_is_refused(names: list[str]) -> None:
    assert isinstance(landing_plan.named_tests(names, REPOSITORY), landing_plan.NameRefused)


def test_a_change_of_rust_code_runs_the_guards_of_the_generated_files() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    assert landing_plan.outputs_of({'rust': 'core/x'}, none)['core_tests'].split() == list(landing_plan.GUARDS_OF_GENERATED_FILES)
    assert landing_plan.outputs_of({}, none)['core_tests'] == ''


def test_the_page_job_runs_for_the_page_and_its_committed_build_only() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    for path, runs in [('webui/src/lib/http.ts', 'true'), ('core/webui-dist/index.html', 'true'), ('core/src/lib.rs', 'false')]:
        assert landing_plan.outputs_of(landing_plan.checks_of([path]), none)['run_webui'] == runs, path


def test_the_page_job_compares_the_committed_build_before_a_step_can_write_it() -> None:
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    job = workflow.partition('\n  webui:\n')[2].partition('\n  scope:\n')[0]
    assert 'run: bun run check:core-dist' in job
    # `bun run build` writes core/webui-dist, so a comparison after it finds no difference.
    assert 'run: bun run build' not in job


def test_a_named_test_starts_its_job_without_a_changed_path() -> None:
    tests = landing_plan.named_tests(['clients/python/tests/unit/test_codec.py'], REPOSITORY)
    assert landing_plan.outputs_of({}, tests)['landing_python'] == 'true'
