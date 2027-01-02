"""The plan of a landing run: which checks the changed paths need, and which tests a name stands for."""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

SCRIPT = Path(__file__).with_name('landing_plan.py')
spec = importlib.util.spec_from_file_location('landing_plan', SCRIPT)
assert spec is not None and spec.loader is not None
landing_plan = importlib.util.module_from_spec(spec)
sys.modules['landing_plan'] = landing_plan
spec.loader.exec_module(landing_plan)

REPOSITORY = landing_plan.REPOSITORY
CORE = landing_plan.CoreCrate('perennial-core', 'core', ('web', 'metrics-endpoint'))
LOWER = landing_plan.CoreCrate('perennial-core-lower', 'core/lower', ())
NO_CORE_TEST = landing_plan.CoreRun((), ())


def outputs_of(checks: dict[str, str], tests: object) -> dict[str, str]:
    """The outputs of a run whose core tests are in the crate perennial-core."""
    filters = landing_plan.core_filters_of(checks, tests)
    return landing_plan.outputs_of(checks, tests, landing_plan.CoreRun(filters, (CORE,)) if filters else NO_CORE_TEST)


def checked(tests: object, repository: Path, *crates: object) -> object:
    return landing_plan.check_filters(tests.core, tests.rust_client_filters, crates or (CORE,), repository)


@pytest.mark.parametrize(
    ('paths', 'checks'),
    [
        (['core/src/lib.rs'], {'outside_crates', 'rust', 'generated', 'fault_harness', 'typescript_codegen'}),
        (['clients/python/perennial/_app.py'], {'python', 'generated'}),
        (['clients/python/bridge/src/lib.rs'], {'rust', 'python', 'generated'}),
        (['clients/typescript/perennial/src/index.ts'], {'typescript', 'generated'}),
        (['CHANGELOG.md', 'website/src/content/docs/changelog.md'], set[str]()),
        (['ci/README.md', 'README.md'], set[str]()),
        (['faults/manifest.toml'], {'fault_harness'}),
        (['.github/workflows/fault-suite.yml'], {'fault_harness'}),
        (['.github/scripts/landing_plan.py', '.github/scripts/test_landing_plan.py'], set[str]()),
        (['faults/tier1/clients/typescript/package.json'], {'typescript', 'fault_harness'}),
        (['webui/src/lib/http.ts'], {'webui', 'rust'}),
        (['webui/package.json'], {'webui'}),
        (['core/webui-dist/index.html'], {'webui', 'rust', 'generated', 'fault_harness', 'typescript_codegen'}),
        (['a_new_folder/x'], {'outside_crates', 'rust', 'generated', 'python', 'typescript', 'webui', 'fault_harness', 'typescript_codegen'}),
        (['.github/scripts/test_run_scopes.py', '.github/workflows/tests-full.yml'], set[str]()),
        (['.github/scripts/check-outside-crates.sh'], {'outside_crates'}),
        (['.github/scripts/core_crates.py'], {'rust', 'generated'}),
        (['.github/scripts/a_new_script.sh'], {'outside_crates', 'rust', 'generated', 'python', 'typescript', 'webui', 'fault_harness', 'typescript_codegen'}),
        (['.github/workflows/tests.yml'], {'rust', 'generated', 'python', 'typescript', 'webui', 'fault_harness', 'typescript_codegen'}),
        (['core/store/src/broker/pools.rs'], {'rust', 'generated', 'fault_harness', 'typescript_codegen'}),
        (['core/model/src/lib.rs'], {'outside_crates', 'rust', 'generated', 'fault_harness', 'typescript_codegen'}),
        (['spec/rust/perennial/src/lib.rs'], {'outside_crates', 'generated'}),
        (['clients/rust/perennial/src/lib.rs'], {'outside_crates', 'rust', 'generated'}),
        (['website/src/content/docs/rust/tasks/errors.md'], set[str]()),
        (['clients/typescript/codegen/src/main.rs'], {'rust', 'generated', 'typescript', 'typescript_codegen'}),
    ],
)
def test_the_changed_paths_choose_the_checks(paths: list[str], checks: set[str]) -> None:
    assert set(landing_plan.checks_of(paths)) == checks


def test_a_ci_script_that_a_crate_outside_the_workspace_uses_starts_their_check() -> None:
    """Each file of .github that the script of that check, a crate of it, or a folder that such a crate compiles names."""
    listed = subprocess.run(
        ['bash', '.github/scripts/check-outside-crates.sh', '--list'], cwd=REPOSITORY, capture_output=True, text=True, check=True
    ).stdout.split()
    found = subprocess.run(
        ['git', 'grep', '-hoE', r'(\.github|\$here)/(scripts/)?[A-Za-z_.-]+\.(sh|py|json|txt)', '--', '.github/scripts/check-outside-crates.sh', *listed],
        cwd=REPOSITORY, capture_output=True, text=True,
    ).stdout.split()
    assert '.github/scripts/surface-cargo.sh' in found
    for path in sorted(set(found)):
        assert 'outside_crates' in landing_plan.checks_of([path]), path



def test_each_name_goes_to_its_runner() -> None:
    names = [
        'workflow_engine::signals',
        'perennial::compile::tests',
        'clients/rust/perennial/tests/statement_log.rs',
        'clients/python/tests/unit/test_codec.py::test_a',
        'clients/typescript/tests/integration/lost_call_parse.test.ts',
        '.github/scripts/test_run_scopes.py',
        '.github/scripts/test_retry_release.py',
    ]
    assert landing_plan.named_tests(names, REPOSITORY) == landing_plan.NamedTests(
        core=('workflow_engine::signals',),
        rust_client_filters=('compile::tests',),
        rust_client_files=('statement_log',),
        python=('clients/python/tests/unit/test_codec.py::test_a',),
        typescript=('tests/integration/lost_call_parse.test.ts',),
        ci_scripts=('.github/scripts/test_run_scopes.py', '.github/scripts/test_retry_release.py'),
    )


@pytest.mark.parametrize(
    'names',
    [
        [],
        ['none', 'workflow_engine::'],
        ['clients/python/tests/unit/test_that_does_not_exist.py'],
        ['tests/unit/test_codec.py'],
        ['clients/rust/tests/e2e/tests/dur_01_orders.rs'],
        ['core/tests/public_surface.rs'],
        ['.github/scripts/landing_plan.py'],
        ['core::tests;echo'],
        ['$(true)'],
        ['--skip'],
    ],
)
def test_a_name_that_starts_nothing_is_refused(names: list[str]) -> None:
    assert isinstance(landing_plan.named_tests(names, REPOSITORY), landing_plan.NameRefused)


def test_a_change_of_rust_code_runs_the_guards_of_the_generated_files() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    assert outputs_of({'rust': 'core/x'}, none)['core_tests'].split() == list(landing_plan.GUARDS_OF_GENERATED_FILES)
    assert outputs_of({}, none)['core_tests'] == ''


def test_each_guard_of_the_generated_files_names_a_test_of_a_core_crate() -> None:
    crates = landing_plan.read_core_crates(REPOSITORY)
    assert not isinstance(crates, landing_plan.CrateListRefused)
    for guard in landing_plan.GUARDS_OF_GENERATED_FILES:
        checked_guard = landing_plan.check_filters((guard,), (), crates, REPOSITORY)
        assert not isinstance(checked_guard, landing_plan.NameRefused), (guard, checked_guard)


def test_a_test_file_of_the_rust_client_is_a_module_or_a_program() -> None:
    folder = 'clients/rust/perennial/tests'
    tests = landing_plan.named_tests([f'{folder}/caller_transaction_e2e.rs', f'{folder}/statement_log.rs'], REPOSITORY)
    outputs = outputs_of({}, tests)
    assert outputs['rust_client_modules'] == 'caller_transaction_e2e::'
    assert outputs['rust_client_programs'] == '--test statement_log'


def test_a_change_of_each_crate_outside_the_workspace_and_of_what_it_is_built_from_starts_their_check() -> None:
    listed = subprocess.run(
        ['bash', '.github/scripts/check-outside-crates.sh', '--list'], cwd=REPOSITORY, capture_output=True, text=True, check=True
    )
    folders = listed.stdout.split()
    assert folders
    for folder in folders:
        manifest = tomllib.loads((REPOSITORY / folder / 'Cargo.toml').read_text(encoding='utf-8'))
        tables = [manifest.get('workspace', {}), manifest]
        needed = [
            given['path']
            for table in tables
            for kind in ('dependencies', 'dev-dependencies', 'build-dependencies')
            for given in table.get(kind, {}).values()
            if isinstance(given, dict) and 'path' in given
        ]
        for path in ('.', *needed):
            changed = os.path.relpath((REPOSITORY / folder / path / 'src/lib.rs').resolve(), REPOSITORY)
            assert 'outside_crates' in landing_plan.checks_of([changed]), f'{folder} is built from {changed}'


def outside_crates_run(
    arguments: list[str], broken: str, folder: Path, repository: Path = REPOSITORY,
) -> tuple[int, list[str], str]:
    """Runs check-outside-crates.sh of `repository` with a cargo that compiles nothing and fails for the crate `broken`.

    Gives the exit status, the `cargo clippy` calls and the output.
    """
    calls = folder / 'calls'
    calls.write_text('', encoding='utf-8')
    cargo = folder / 'cargo'
    cargo.write_text(
        '#!/usr/bin/env bash\n'
        'case "$1" in\n'
        '  metadata) echo \'{"packages": [{"name": "one"}]}\' ;;\n'
        f'  clippy) echo "$*" >> "{calls}"; case "$*" in *" {broken}/Cargo.toml") exit 101 ;; esac ;;\n'
        'esac\n',
        encoding='utf-8',
    )
    cargo.chmod(0o755)
    done = subprocess.run(
        ['bash', '.github/scripts/check-outside-crates.sh', *arguments],
        cwd=repository,
        capture_output=True,
        text=True,
        env={**os.environ, 'PATH': f'{folder}{os.pathsep}{os.environ["PATH"]}'},
    )
    return done.returncode, calls.read_text(encoding='utf-8').splitlines(), done.stdout + done.stderr


def test_the_crates_outside_the_workspace_compile_by_the_same_command_in_groups_as_in_one_run(tmp_path: Path) -> None:
    status, whole, _output = outside_crates_run([], 'none', tmp_path)
    assert status == 0
    listed = [call.rsplit(' ', 1)[1].removesuffix('/Cargo.toml') for call in whole]
    assert len(listed) > 2

    grouped: list[str] = []
    for group in (listed[:2], listed[2:]):
        status, calls, _output = outside_crates_run(['--compile', *group], 'none', tmp_path)
        assert status == 0
        grouped += calls
    assert grouped == whole


def test_one_broken_crate_fails_the_run_and_the_others_are_checked_too(tmp_path: Path) -> None:
    listed = outside_crates_run(['--list'], 'none', tmp_path)[2].splitlines()
    group = [folder for folder in listed if not folder.startswith('not compiled')][:3]
    for arguments, count in ((['--compile', *group], len(group)), ([], None)):
        status, calls, output = outside_crates_run(arguments, group[0], tmp_path)
        assert status == 1
        assert f'Cargo.lock is not complete: {group[0]}\n' in output
        assert len(calls) == count or (count is None and len(calls) > len(group))


def test_a_listed_crate_is_found_in_a_list_that_is_longer_than_a_pipe_holds(tmp_path: Path) -> None:
    repository = tmp_path / 'repository'
    script = repository / '.github/scripts/check-outside-crates.sh'
    script.parent.mkdir(parents=True)
    shutil.copy2(SCRIPT.with_name(script.name), script)
    # A pipe of Linux holds 65,536 bytes by default (pipe(7)): these names take more, so a writer waits for its reader.
    names = [f'{number:03}-{"a" * 200}' for number in range(400)]
    assert sum(len(name) + 1 for name in names) > 65_536
    for name in names:
        (repository / name).mkdir()
        (repository / name / 'Cargo.toml').write_text('[workspace]\n', encoding='utf-8')
    subprocess.run(['git', 'init', '-q'], cwd=repository, check=True)
    subprocess.run(['git', 'add', '.'], cwd=repository, check=True)

    status, calls, output = outside_crates_run(['--compile', names[0]], 'none', tmp_path, repository)

    assert status == 0, output
    assert len(calls) == 1


@pytest.mark.parametrize(
    ('folders', 'cause'),
    [
        ([], '--compile needs the folder of at least one crate'),
        (['no/such/crate'], 'no/such/crate is no folder that --list prints'),
        (['core/fuzz'], 'core/fuzz is no folder that --list prints'),
    ],
)
def test_a_group_with_no_crate_or_a_foreign_one_is_refused_before_a_compile(
    folders: list[str], cause: str, tmp_path: Path,
) -> None:
    status, calls, output = outside_crates_run(['--compile', *folders], 'none', tmp_path)
    assert status == 1
    assert cause in output
    assert calls == []


def test_the_page_job_runs_for_the_page_and_its_committed_build_only() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    for path, runs in [('webui/src/lib/http.ts', 'true'), ('core/webui-dist/index.html', 'true'), ('core/src/lib.rs', 'false')]:
        assert (',webui,' in outputs_of(landing_plan.checks_of([path]), none)['jobs']) == (runs == 'true'), path


def test_the_page_job_compares_the_committed_build_before_a_step_can_write_it() -> None:
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    job = workflow.partition('\n  webui:\n')[2].partition('\n  scope:\n')[0]
    assert 'run: bun run check:core-dist' in job
    # `bun run build` writes core/webui-dist, so a comparison after it finds no difference.
    assert 'run: bun run build' not in job


def test_the_typescript_codegen_check_runs_for_the_inputs_of_its_generator_only() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    for path, runs in [
        ('core/model/src/core/codec/strict_read.rs', 'true'),
        ('clients/typescript/codegen/model/reason-catalogs.toml', 'true'),
        ('clients/typescript/perennial/package.json', 'true'),
        ('clients/typescript/perennial/src/_catalog/catalog.ts', 'true'),
        ('clients/typescript/perennial/src/engine/reason_codes.ts', 'true'),
        ('Cargo.lock', 'true'),
        ('clients/typescript/perennial/src/index.ts', 'false'),
        ('clients/python/perennial/_app.py', 'false'),
        ('website/src/content/docs/cli.md', 'false'),
    ]:
        assert outputs_of(landing_plan.checks_of([path]), none)['run_typescript_codegen'] == runs, path


def test_the_generated_files_job_checks_the_typescript_files_in_a_landing_when_the_plan_says_so() -> None:
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    assert 'run_typescript_codegen: ${{ steps.landing.outputs.run_typescript_codegen }}' in workflow
    job = workflow.partition('\n  generated-files:\n')[2].partition('\n  landing-core-tests:\n')[0]
    step = job.partition('- name: Check the generated TypeScript files\n')[2].partition('\n\n')[0]
    assert "if: inputs.scope == 'landing' && needs.scope.outputs.run_typescript_codegen == 'true'" in step
    assert 'run: cargo run -p perennial-typescript-codegen -- check clients/typescript/perennial' in step


def test_the_python_generators_with_no_rust_build_are_checked_in_both_scopes() -> None:
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    job = workflow.partition('\n  generated-files:\n')[2].partition('\n  landing-core-tests:\n')[0]
    script = (REPOSITORY / '.github/scripts/check-generated-files.sh').read_text(encoding='utf-8')
    for command in (
        'python3 -I clients/python/tools/gen_init.py --check spec/python/perennial clients/python/perennial',
        'python3 -I scripts/gen_build_text.py --check',
    ):
        step = job.partition(f'run: {command}')[0].rpartition('- name:')[2]
        assert "if: inputs.scope != 'landing'" in step, command
        assert command in script, command
    assert 'for page in metric-reference outbox-ddl changelog llms-txt; do' in script


def test_a_change_of_a_core_crate_or_of_the_faults_runs_the_unit_tests_of_the_fault_harness() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    for path, runs in [
        ('core/worker/src/worker/liveness.rs', 'true'),
        ('core/store/src/broker/pools.rs', 'true'),
        ('faults/tier1/harness/verdicts.py', 'true'),
        ('clients/rust/perennial/src/lib.rs', 'false'),
        ('README.md', 'false'),
    ]:
        assert outputs_of(landing_plan.checks_of([path]), none)['run_fault_harness'] == runs, path


def started_by(paths: list[str], *names: str) -> dict[str, str]:
    """The outputs of a plan that start something."""
    tests = landing_plan.with_the_guards_of(paths, landing_plan.named_tests(names or ['none'], REPOSITORY))
    return {name: value for name, value in outputs_of(landing_plan.checks_of(paths), tests).items() if value not in ('', 'false')}


SCRIPTS = '.github/scripts'


@pytest.mark.parametrize(
    ('paths', 'started'),
    [
        (
            ['.github/workflows/fault-suite.yml'],
            {
                'jobs': ',contract-check,rust-fmt,',
                'run_fault_harness': 'true',
                'ci_script_tests': f'{SCRIPTS}/test_group_verify.py {SCRIPTS}/test_images.py {SCRIPTS}/test_copy_images.py '
                f'{SCRIPTS}/test_steps_fail_through_a_pipe.py',
            },
        ),
        (
            [f'{SCRIPTS}/landing_plan.py', f'{SCRIPTS}/test_landing_plan.py'],
            {'jobs': ',contract-check,rust-fmt,', 'ci_script_tests': f'{SCRIPTS}/test_landing_plan.py {SCRIPTS}/test_run_scopes.py'},
        ),
    ],
)
def test_a_change_of_a_guarded_file_runs_its_guards_and_nothing_more(paths: list[str], started: dict[str, str]) -> None:
    assert started_by(paths) == started


def test_a_guard_that_is_named_too_runs_once() -> None:
    started = started_by([f'{SCRIPTS}/landing_plan.py'], f'{SCRIPTS}/test_retry_release.py', f'{SCRIPTS}/test_run_scopes.py')
    assert started['ci_script_tests'] == f'{SCRIPTS}/test_retry_release.py {SCRIPTS}/test_run_scopes.py {SCRIPTS}/test_landing_plan.py'


def test_each_guarded_file_and_each_of_its_guards_exists() -> None:
    for path, guards in landing_plan.SCRIPT_TESTS_OF_PATH.items():
        assert [name for name in (path, *guards) if not (REPOSITORY / name).is_file()] == []


def test_the_job_of_the_fault_harness_runs_both_folders_when_the_plan_says_so() -> None:
    workflow = (REPOSITORY / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    job = workflow.partition('\n  landing-fault-harness:\n')[2].partition('\n  landing-python:\n')[0]
    assert "if: inputs.scope == 'landing' && needs.scope.outputs.run_fault_harness == 'true'" in job
    for tier in ('tier1', 'tier2'):
        assert f'-c faults/{tier}/pytest.ini --rootdir . faults/{tier}/tests_unit' in job


def test_a_named_test_starts_its_job_without_a_changed_path() -> None:
    tests = landing_plan.named_tests(['clients/python/tests/unit/test_codec.py'], REPOSITORY)
    assert outputs_of({}, tests)['landing_python'] == 'true'


def test_a_test_of_the_ci_scripts_has_a_job_of_its_own() -> None:
    tests = landing_plan.named_tests(['.github/scripts/test_run_scopes.py'], REPOSITORY)
    outputs = outputs_of({}, tests)
    assert outputs['ci_script_tests'] == '.github/scripts/test_run_scopes.py'
    assert outputs['landing_python'] == 'false'


def crate(repository: Path, root_file: str, text: str) -> None:
    root = repository / root_file
    root.parent.mkdir(parents=True)
    root.write_text(text, encoding='utf-8')


MACRO_OF_TESTS = 'macro_rules! cases { ($name:ident) => { #[test] fn $name() {} }; }\n'


def test_a_filter_with_a_test_in_its_crate_is_checked(tmp_path: Path) -> None:
    crate(tmp_path, CORE.root_file, 'mod signals { #[test] fn a_signal_arrives() {} }')
    crate(tmp_path, landing_plan.RUST_CLIENT_LIBRARY, 'mod calls { #[tokio::test] async fn a_call_ends() {} }')
    tests = landing_plan.named_tests(['signals::a_', 'perennial::calls::'], tmp_path)
    assert checked(tests, tmp_path) == (landing_plan.CoreRun(('signals::a_',), (CORE,)), ())


@pytest.mark.parametrize(
    ('name', 'cause'),
    [
        ('signals::gone', 'no test has this filter in its name in the crate of core/src/lib.rs'),
        ('perennial::signals', 'no test has this filter in its name in the crate of clients/rust/perennial/src/lib.rs'),
        ('writes_a_file', 'only ignored tests have this filter in their names in the crate of core/src/lib.rs'),
    ],
)
def test_a_filter_with_no_test_that_runs_is_refused(tmp_path: Path, name: str, cause: str) -> None:
    crate(tmp_path, CORE.root_file, 'mod signals { #[test] fn a() {} #[test] #[ignore = "x"] fn writes_a_file() {} }')
    crate(tmp_path, landing_plan.RUST_CLIENT_LIBRARY, 'mod calls { #[test] fn a() {} }')
    assert checked(landing_plan.named_tests([name], tmp_path), tmp_path) == landing_plan.NameRefused(name, cause)


def test_a_filter_that_only_a_macro_can_meet_is_allowed_with_a_note(tmp_path: Path) -> None:
    crate(tmp_path, CORE.root_file, MACRO_OF_TESTS + 'mod walks { cases!(a_walk_ends); }')
    found = checked(landing_plan.named_tests(['walks::a_walk'], tmp_path), tmp_path)
    assert found == (landing_plan.CoreRun(('walks::a_walk',), (CORE,)), ('walks::a_walk',))


@pytest.mark.parametrize(
    ('names', 'crates'),
    [
        (['signals::'], (CORE,)),
        (['rows::'], (LOWER,)),
        (['rows::', 'signals::'], (CORE, LOWER)),
        # A part of a name can stand in both crates: both run it.
        (['tests::'], (CORE, LOWER)),
    ],
)
def test_a_run_takes_the_crates_that_have_a_named_test(tmp_path: Path, names: list[str], crates: tuple[object, ...]) -> None:
    crate(tmp_path, CORE.root_file, 'mod signals { mod tests { #[test] fn a() {} } }')
    crate(tmp_path, LOWER.root_file, 'mod rows { mod tests { #[test] fn a() {} } }')
    found = checked(landing_plan.named_tests(names, tmp_path), tmp_path, CORE, LOWER)
    assert found == (landing_plan.CoreRun(tuple(names), crates), ())


def test_a_filter_with_no_test_in_any_crate_is_refused_with_the_names_of_all(tmp_path: Path) -> None:
    crate(tmp_path, CORE.root_file, 'mod signals { #[test] fn a() {} }')
    crate(tmp_path, LOWER.root_file, 'mod rows { #[test] #[ignore = "x"] fn writes_a_file() {} }')
    crates = 'in the crate of core/src/lib.rs or of core/lower/src/lib.rs'
    for name, cause in [('gone', 'no test has this filter in its name'), ('writes_a', 'only ignored tests have this filter in their names')]:
        assert checked(landing_plan.named_tests([name], tmp_path), tmp_path, CORE, LOWER) == landing_plan.NameRefused(name, f'{cause} {crates}')


def test_the_run_of_the_core_names_its_crates_and_their_features_for_cargo() -> None:
    none = landing_plan.named_tests(['none'], REPOSITORY)
    assert landing_plan.outputs_of({}, none, NO_CORE_TEST)['core_test_crates'] == ''
    run = landing_plan.CoreRun(('a::b',), (CORE, LOWER))
    outputs = landing_plan.outputs_of({}, none, run)
    assert outputs['core_test_crates'] == '-p perennial-core -p perennial-core-lower --features perennial-core/web,perennial-core/metrics-endpoint'


def run_plan(repository: Path, tests: str) -> subprocess.CompletedProcess[str]:
    """Runs the program as the workflow does, in a small repository whose core has a macro of tests."""
    scripts = repository / '.github/scripts'
    scripts.mkdir(parents=True)
    for name in ('landing_plan.py', 'rust_test_names.py', 'core_crates.py'):
        shutil.copy2(SCRIPT.with_name(name), scripts / name)
    crate_list = repository / 'core/tests/fixtures/crates.toml'
    crate_list.parent.mkdir(parents=True)
    shutil.copy2(REPOSITORY / 'core/tests/fixtures/crates.toml', crate_list)
    listed = landing_plan.read_core_crates(REPOSITORY)
    assert isinstance(listed, tuple), listed
    for lower in (each for each in listed if each.root_file != CORE.root_file):
        crate(repository, lower.root_file, '')
    crate(repository, CORE.root_file, MACRO_OF_TESTS + 'mod walks { cases!(a_walk_ends); }')
    # A graph of one part, for a tree with one package.
    (repository / 'scripts').mkdir()
    shutil.copy2(REPOSITORY / 'scripts/repository_graph.py', repository / 'scripts/repository_graph.py')
    (repository / 'scripts/repository_graph.toml').write_text(
        'every_package_uses = []\npackages = {}\nparts = { all = { files = ["core/", "clients/", "scripts/", ".github/", "Cargo.toml", "rust-toolchain.toml"] } }\n[targets.all]\ncheck = "rust"\nreads = ["all"]\n', encoding='utf-8'
    )
    shutil.copy2(REPOSITORY / 'rust-toolchain.toml', repository / 'rust-toolchain.toml')
    (repository / 'Cargo.toml').write_text('[package]\nname = "a-tree"\nversion = "0.0.0"\n[lib]\npath = "core/src/lib.rs"\n', encoding='utf-8')
    crate(repository, landing_plan.RUST_CLIENT_LIBRARY, 'mod calls { #[test] fn a() {} }')
    (repository / 'clients/rust/perennial/Cargo.toml').write_text('[[test]]\nname = "a_program"\n', encoding='utf-8')
    author = ['-c', 'user.name=test', '-c', 'user.email=test@localhost', '-c', 'commit.gpgsign=false']
    for command in (['init', '-q'], ['add', '.'], [*author, 'commit', '-q', '-m', 'a tree']):
        subprocess.run(['git', *command], cwd=repository, check=True)
    environment = {name: value for name, value in os.environ.items() if name != 'GITHUB_OUTPUT'}
    return subprocess.run(
        [sys.executable, '-I', str(scripts / 'landing_plan.py'), '--base', 'HEAD', '--tests', tests],
        capture_output=True, text=True, check=False, env=environment,
    )


def test_the_program_ends_with_2_for_a_filter_with_no_test(tmp_path: Path) -> None:
    planned = run_plan(tmp_path, 'perennial::a_module_with_no_test')
    assert planned.returncode == 2
    assert planned.stderr.startswith('::error::perennial::a_module_with_no_test: no test has this filter in its name')


def test_the_plan_names_each_filter_that_the_source_does_not_decide(tmp_path: Path) -> None:
    planned = run_plan(tmp_path, 'walks::a_walk')
    assert planned.returncode == 0, planned.stderr
    assert '- note: the source does not decide whether a test has `walks::a_walk` in its name' in planned.stdout


@pytest.mark.parametrize(
    ('path', 'words'),
    [
        ('core/model/src/events/feed_codes.rs', ['metric labels', 'scans of the source of the core', 'installed schema', 'statement layer']),
        ('core/telemetry/src/telemetry/catalog_snapshot.txt', ['metric labels', 'alerts', 'installed schema']),
        ('deploy/prometheus/perennial-alerts.yaml', ['metric labels', 'alerts']),
        ('website/src/content/docs/rust/tasks/errors.md', ['Rust blocks of the docs pages', 'searches through the texts']),
        ('clients/rust/perennial/.agents/skills/perennial/tasks.md', ['Rust blocks of the docs pages', 'searches through the texts']),
        ('clients/python/perennial/core/docs_fetcher.py', ['may raise', 'types of the Python client', 'searches through the texts', 'Python pages of the codes', 'skill files of the Python', 'README of the Python']),
        ('clients/python/tests/unit/test_codec.py', ['types of the Python client']),
        ('spec/rust/perennial/src/runs.rs', ['exhaustive', 'searches through the texts']),
        (
            'clients/typescript/tests/integration/run_ref_from_id.test.ts',
            ['lint of the TypeScript client', 'Oxlint on the TypeScript client', 'types of the TypeScript client', 'TypeScript blocks of the docs pages'],
        ),
        ('core/store/baseline/0001_schema.sql', ['row rules', 'scans of the source of the core', 'installed schema', 'contract of the schema']),
        ('core/contract/contract.snapshot', ['installed schema', 'contract of the schema']),
        ('clients/python/tests/unit/test_raise_discipline.py', ['may raise', 'types of the Python client']),
        ('core/worker/src/worker/claim_pass.rs', ['scans of the source of the core', 'installed schema']),
        ('README.md', ['searches through the texts', 'README of the Python']),
    ],
)
def test_a_changed_file_asks_for_the_guards_that_read_it(path: str, words: list[str]) -> None:
    found = landing_plan.guards_of([path])
    assert len(found) == len(words)
    assert all(word in guard.name and because == path for word, (guard, because) in zip(words, found, strict=True))


def test_each_guard_reads_files_and_starts_a_test_that_exist() -> None:
    listed = subprocess.run(['git', 'ls-files'], cwd=REPOSITORY, capture_output=True, text=True, check=True).stdout.split('\n')
    for guard in landing_plan.GUARDS_OF_FILES:
        for word in guard.command:
            file = word.partition('::')[0]
            if file.startswith(('clients/', 'scripts/', '.github/', 'faults/')) and file.endswith(('.py', '.toml', '.ts', '.sh')):
                assert file in listed, (guard.name, word)
        filters = [word for word in guard.command if '::' in word and '.py::' not in word]
        assert all(landing_plan.read_crate(REPOSITORY / 'core/src/lib.rs').match(name) is landing_plan.Match.RUNS for name in filters), guard.name


def test_the_program_prints_each_guard_as_json_and_nothing_else(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(landing_plan, 'select_change', lambda repository, since: landing_plan.GRAPH.select(['spec/rust/perennial/src/runs.rs']))
    monkeypatch.setattr(sys, 'argv', ['landing_plan.py', '--base', 'HEAD', '--guards'])
    assert landing_plan.main() == 0
    lines = capsys.readouterr().out.splitlines()
    assert [json.loads(line)['command'][-1] for line in lines] == ['exhaustive_enums', 'clients/python/tests/texts/test_searches.py']
