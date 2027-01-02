"""A pull request and a push start the jobs of tests.yml and deploy-docs.yml that their changed files need, by the dependency graph."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))

import repository_graph  # noqa: E402

GRAPH = repository_graph.read_graph(ROOT)
TESTS, DOCS = (yaml.safe_load((ROOT / workflow).read_text(encoding='utf-8')) for workflow in repository_graph.WORKFLOWS_OF_THE_JOBS)
TEXTS = repository_graph.texts_of_the_jobs(ROOT)
DECLARED = GRAPH.declared['jobs']
JOBS = {**TESTS['jobs'], **DOCS['jobs']}
# They choose, or they come after the choice and check nothing.
NOT_CHOSEN = {'scope', 'choose', 'deploy'}
# These run in a run that is started by hand with a scope of its own, and never for a pull request.
OF_ANOTHER_SCOPE = {'write-generated-files', *(name for name in JOBS if name.startswith('landing-'))}
A_PAGE = {'docs-build', 'texts'}
RUST_CLIENT = {'texts', 'python-wheel', 'unit', 'rust', 'rust-e2e', 'rust-scenarios', 'rust-fmt', 'rust-lint', 'outside-crates', 'generated-files'}


def targets_of(*paths: str) -> set[str]:
    return set(GRAPH.select(paths, repository_graph.Run.RELEASE).targets)


def started_by(*paths: str) -> set[str]:
    chosen = GRAPH.select(paths, repository_graph.Run.RELEASE)
    return set(repository_graph.jobs_of(GRAPH, chosen.targets, paths, TEXTS))


@pytest.mark.parametrize(('paths', 'jobs'), [
    (['CONTRIBUTING.md', 'docs/other.md'], {'texts'}),
    (['docs/assets/readme/queue-throughput.png'], A_PAGE),
    (['README.md'], {'texts'}),
    (['CHANGELOG.md', 'website/src/content/docs/changelog.md'], A_PAGE),
    (['README.md', 'website/public/llms.txt', 'website/src/assets/readme/queue-throughput.png', 'website/src/content/docs/benchmarks.md', 'website/src/content/docs/index.mdx'], A_PAGE),
    (['website/src/content/docs/rust/quick-start/getting-started.md'], A_PAGE | {'outside-crates'}),
    (['website/src/content/docs/typescript/quick-start/getting-started.md'], A_PAGE | {'typescript-pages'}),
    (['clients/rust/perennial/src/runs.rs'], RUST_CLIENT),
])
def test_a_change_starts_only_the_jobs_that_it_needs(paths: list[str], jobs: set[str]) -> None:
    assert started_by(*paths) == jobs


SITE, SEARCHES = 'the build of the site', 'the searches through the texts'
EVERY_FILE = 'the searches through every file'
EXAMPLES = 'first stage: the Python examples of the docs'


@pytest.mark.parametrize(('paths', 'targets'), [
    (['website/src/content/docs/benchmarks.md'], {SITE, SEARCHES}),
    (['website/src/content/docs/quick-start/getting-started.md'], {SITE, SEARCHES, EXAMPLES}),
    (['website/src/content/docs/tasks/errors.md'], {SITE, SEARCHES, 'the Python pages of the codes'}),
    (['website/src/content/docs/typescript/tasks/errors.md'], {SITE, SEARCHES, 'the TypeScript page of the codes', 'the TypeScript blocks of the docs pages and the skill files'}),
    (['website/src/content/docs/troubleshooting/pgbouncer.md'], {SITE, SEARCHES, 'the page of PgBouncer', EXAMPLES}),
    (['website/src/content/docs/workers/heartbeats-recovery.md'], {SITE, SEARCHES, 'the limits that the fault rows cite', EXAMPLES}),
    (['website/src/content/docs/concepts/guarantees.md'], {SITE, SEARCHES, 'the guarantees page against its evidence'}),
    (['README.md'], {SEARCHES, 'the README of the Python package'}),
    (['CHANGELOG.md'], {SITE, SEARCHES, 'the two changelogs'}),
    (['website/src/content/docs/changelog.md'], {SITE, SEARCHES, 'the two changelogs'}),
])
def test_a_change_of_a_text_starts_exactly_what_opens_it(paths: list[str], targets: set[str]) -> None:
    assert all((ROOT / path).is_file() for path in paths)
    assert targets_of(*paths) == targets | {EVERY_FILE}


def test_no_text_starts_a_build_of_the_product() -> None:
    """The rule for each page, changelog, README and skill file of the repository, also for one that is added later."""
    tracked = subprocess.run(['git', 'ls-files', '*.md', '*.mdx'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    texts = [path for path in tracked if path.startswith('website/src/content/') or path in ('README.md', 'CHANGELOG.md', 'CONTRIBUTING.md')]
    assert len(texts) > 150
    blocks = {'the Rust blocks of the docs pages and the skill files', 'the TypeScript blocks of the docs pages and the skill files'}
    allowed = {SITE, EXAMPLES, *blocks, *(name for name in DECLARED['texts']['targets'])}
    assert {path: found for path in texts if (found := targets_of(path) - allowed)} == {}
    assert {path: found for path in texts if (found := started_by(path) - {'docs-build', 'texts', 'outside-crates', 'typescript-pages'})} == {}


@pytest.mark.parametrize('path', ['webui/src/app.css', 'deploy/prometheus/perennial-alerts.yaml', 'core/model/src/lib.rs', 'README.md', 'docs/x.md'])
def test_every_change_starts_the_searches_through_every_file(path: str) -> None:
    """A conflict mark, or the name of a path that is gone, can stand in any file."""
    assert EVERY_FILE in targets_of(path) and 'texts' in started_by(path)


def test_a_text_check_has_a_command_that_builds_nothing() -> None:
    for name in DECLARED['texts']['targets']:
        if name != EXAMPLES:
            words = ' '.join(repository_graph.command_of(GRAPH.targets[name], GRAPH.declared))
            assert '--no-project' in words or words.startswith('python3 -I '), name


RECORDER = """
import os, runpy, sys
opened = set()
def record(event, arguments):
    if event in ('open', 'os.listdir', 'os.scandir') and arguments and isinstance(arguments[0], (str, bytes)):
        opened.add(os.path.realpath(os.fsdecode(arguments[0])))
sys.addaudithook(record)
wanted, sys.argv = sys.argv[1], sys.argv[2:]
try:
    runpy.run_path(sys.argv[0], run_name='__main__')
finally:
    root = os.getcwd() + os.sep
    open(wanted, 'w').write(''.join(sorted(path.removeprefix(root) + chr(10) for path in opened if path.startswith(root) and os.path.isfile(path))))
"""


def opened_by(command: tuple[str, ...], record: Path) -> set[str]:
    """The files of the repository that the command opens. It finds no compiled Python, so it opens each source."""
    if command[:2] == ('python3', '-I'):
        command = (sys.executable, '-c', RECORDER, str(record), *command[2:])
    elif 'faults/evidence_page' in command:
        command = (sys.executable, '-c', RECORDER, str(record), *command[command.index('faults/evidence_page'):])
    else:
        command = (*command, f'--record-opened-files={record}')
    done = subprocess.run(command, cwd=ROOT, env=os.environ | {'PYTHONPYCACHEPREFIX': f'{record}-compiled'}, capture_output=True, text=True, check=False)
    assert done.returncode in (0, 5), done.stdout + done.stderr  # 5: pytest ran no test
    return set(record.read_text(encoding='utf-8').splitlines())


def test_each_file_that_a_text_check_opens_starts_it(tmp_path: Path) -> None:
    """The rules are complete by this record of the real reads, and not by a search for names."""
    tracked = set(subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines())
    prefix = tuple(GRAPH.declared['text_pytest'])
    # The plugin imports a part of the client for every test. A change of it starts the check that uses that part.
    by_the_plugin = opened_by((*prefix, 'clients/python/tests/texts/test_changelogs.py', '-k', 'no_such_test'), tmp_path / 'plugin')
    assert 'clients/python/perennial/_reasons.py' in by_the_plugin
    lost: dict[str, list[str]] = {}
    for number, name in enumerate(DECLARED['texts']['targets']):
        if name == EXAMPLES:
            continue
        command = repository_graph.command_of(GRAPH.targets[name], GRAPH.declared)
        opened = opened_by(command, tmp_path / str(number)) & tracked
        assert opened, name
        unknown = sorted(path for path in opened - (by_the_plugin if command[: len(prefix)] == prefix else set[str]()) if name not in targets_of(path))
        if unknown:
            lost[name] = unknown[:10]
    assert lost == {}


@pytest.mark.parametrize(('path', 'targets'), [
    ('spec/model/reasons.toml', {'the Python pages of the codes', 'the TypeScript page of the codes', 'the generated files'}),
    ('website/scripts/process_loss_codes.py', {'the Python pages of the codes', 'the TypeScript page of the codes', SITE}),
    ('website/scripts/errors_reference_alone.py', {'the Python pages of the codes', 'the generated files', 'the tests of the scripts'}),
    ('spec/programs/python/heldout/q19_car_rental_deposit_holds/tasks.py', {SEARCHES}),
    ('spec/rust/perennial/src/runs.rs', {SEARCHES}),
    ('DOCUMENTATION_STANDARD.md', {'the skill files of the Python package'}),
])
def test_a_file_that_a_program_of_the_texts_reads_starts_it(path: str, targets: set[str]) -> None:
    assert (ROOT / path).is_file() and targets <= targets_of(path)


def chosen_with(*paths: str) -> set[str]:
    """The output `targets`, as the program makes it for these changed files."""
    targets = targets_of(*paths)
    jobs = repository_graph.jobs_of(GRAPH, targets, paths, TEXTS)
    return repository_graph.targets_for_the_steps(GRAPH, targets, jobs, paths)


def test_a_file_that_a_step_names_runs_its_whole_job_also_beside_another_target() -> None:
    """The step of crossclient-unit.sh asks for 'Python unit tests'. A file of the alerts starts the same job for another target."""
    alerts, script = 'deploy/prometheus/perennial-alerts.yaml', '.github/scripts/crossclient-unit.sh'
    assert 'Python unit tests' in chosen_with(script)
    for paths in ((alerts, script), (script, alerts)):
        assert repository_graph.targets_of_the_job(GRAPH, 'unit') <= chosen_with(*paths), paths


def test_each_script_that_a_workflow_calls_runs_every_step_of_its_job() -> None:
    tracked = set(subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines())
    called = {(job, word) for job in DECLARED for word in {word.removeprefix('./') for word in re.findall(r'[\w./-]+/[\w./-]+\.(?:sh|py|ts|mjs)', TEXTS[job])} & tracked}
    assert len(called) > 15
    assert {(job, script) for job, script in called if not repository_graph.targets_of_the_job(GRAPH, job) <= chosen_with(script)} == set()


def test_each_test_that_reads_texts_stands_in_a_command() -> None:
    """A test of texts that no command names would run in no pull request that changes a text only."""
    commands = {word.partition('::')[0] for name in DECLARED['texts']['targets'] if 'command' in GRAPH.targets[name] for word in GRAPH.targets[name]['command']}
    tests = {path.relative_to(ROOT).as_posix() for path in (ROOT / 'clients/python/tests/texts').glob('test_*.py')}
    assert len(tests) >= 6 and tests <= commands
    assert {f'.github/scripts/test_{name}.py' for name in ('no_conflict_marks', 'install_texts_name_the_packages', 'core_layout')} <= commands
    assert 'faults/tier1/tests_unit/test_documented_limits.py' in commands


def test_every_file_is_read_by_a_target_or_says_why_it_is_not() -> None:
    tracked = subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    searches = {name for name, target in GRAPH.targets.items() if target.get('reads_every_file')}
    reached = GRAPH.targets_of_nodes(repository_graph.Run.RELEASE)
    alone = {path for path in tracked if not reached.get(GRAPH.owner_of(path) or '', frozenset()) - searches}
    assert {path for path in alone if not GRAPH.parts.get(GRAPH.owner_of(path) or '', {}).get('read_by_no_proof', '').strip()} == set()


@pytest.mark.parametrize('block', ['```python\n```', '~~~python\n~~~', '``` python\n```', '```py\n```', '  ```python title="a.py"\n  ```', '<!-- check: skip -- why -->', '```text\nan open fence'])
def test_each_form_of_a_block_starts_the_check_of_the_blocks(tmp_path: Path, block: str) -> None:
    assert block_targets(tmp_path, f'a text\n\n{block}\n') == {'blocks'}


@pytest.mark.parametrize(('name', 'languages', 'marker'), [
    ('the Rust blocks of the docs pages and the skill files', ('rust',), 'rust-check:'), ('the TypeScript blocks of the docs pages and the skill files', ('ts', 'typescript'), 'ts-check:'),
])
def test_the_blocks_of_the_other_clients_have_the_same_forms(name: str, languages: tuple[str, ...], marker: str) -> None:
    pattern = re.compile(GRAPH.targets[name]['only_with'], re.MULTILINE | re.IGNORECASE)
    for text in (f'<!-- {marker} skip -- why -->', *(f'{fence}{space}{language}' for language in languages for fence in ('```', '~~~', '  ````') for space in ('', ' '))):
        assert pattern.search(text), text
    assert not pattern.search('```python')


def test_a_page_without_such_a_block_does_not(tmp_path: Path) -> None:
    assert block_targets(tmp_path, 'a text about python\n\n```bash\npython x.py\n```\n') == set()


def block_targets(root: Path, page: str) -> set[str]:
    targets = {'blocks': {'reads': ['website'], 'only_with': GRAPH.targets[EXAMPLES]['only_with']}}
    graph = repository_graph.Graph(root, [], {'parts': {'website': {'files': ['website/']}}, 'packages': {}, 'targets': targets, 'every_package_uses': []})
    (root / 'website').mkdir()
    (root / 'website/page.md').write_text(page, encoding='utf-8')
    return set(graph.select(['website/page.md']).targets)


@pytest.mark.parametrize(('chosen', 'code'), [
    ('[]', 2), ('["Python unit tests"]', 2), ('["no such target"]', 2), ('["the two changelogs", "no such target"]', 2), ('[7]', 2), ('{}', 2), ('["the two changelogs"]', 0), ('["the two changelogs", "perennial-core: unit tests"]', 0),
])
def test_the_runner_of_the_text_checks_refuses_a_choice_that_runs_nothing(chosen: str, code: int) -> None:
    done = subprocess.run([sys.executable, '-I', '.github/scripts/run_chosen_checks.py', 'texts'], cwd=ROOT, env=os.environ | {'CHOSEN': chosen}, capture_output=True, text=True, check=False)
    assert done.returncode == code, done.stdout + done.stderr


def test_the_runner_is_red_when_one_check_is() -> None:
    chosen = {'the two changelogs': 1, 'the page of PgBouncer': 0}
    program = f"""
import json, os, subprocess, sys, types
sys.path.insert(0, '.github/scripts')
import run_chosen_checks as runner
codes = iter({list(chosen.values())})
runner.subprocess = types.SimpleNamespace(run=lambda *_, **__: types.SimpleNamespace(returncode=next(codes)))
os.environ['CHOSEN'] = json.dumps({list(chosen)})
sys.exit(runner.main(['texts']))
"""
    done = subprocess.run([sys.executable, '-c', program], cwd=ROOT, capture_output=True, text=True, check=False)
    assert done.returncode == 1 and 'RED' in done.stdout and 'green' in done.stdout, done.stdout + done.stderr


def test_each_folder_of_the_python_tests_is_type_checked() -> None:
    folders = {path.parent.name for path in (ROOT / 'clients/python/tests').glob('*/*.py')} - {'fixtures'}
    for file in ('clients/python/tools/typecheck.sh', '.github/workflows/tests.yml', '.github/workflows/group-verify.yml'):
        text = (ROOT / file).read_text(encoding='utf-8')
        command = re.search(r'pyright -p pyproject\.toml perennial tools.*?tests/unit', text, re.S)
        assert command, file
        listed = set(re.findall(r'tests/(\w+)', command[0]))
        assert folders <= listed, (file, folders - listed)


def test_a_check_of_the_texts_runs_wherever_the_python_and_typescript_tests_run() -> None:
    for name in ('texts', 'ci-scripts', 'typescript-pages'):
        assert JOBS[name]['if'].startswith("contains('full rehearsal clients', "), name
    steps = [step for job in yaml.safe_load((ROOT / '.github/workflows/group-verify.yml').read_text(encoding='utf-8'))['jobs'].values() for step in job.get('steps', [])]
    texts = next(step for step in steps if step.get('id') == 'python-texts')
    with_a_command = [name for name in DECLARED['texts']['targets'] if 'command' in GRAPH.targets[name] and name != 'the guarantees page against its evidence']
    assert sorted(json.loads(texts['env']['CHOSEN'])) == sorted(with_a_command)
    assert any('clients/typescript/ci/docs-blocks.sh' in step.get('run', '') for step in steps)


def test_the_tests_of_the_scripts_run_as_folders() -> None:
    """A list of files lacked test_repository_graph.py and another one."""
    runs = [step['run'] for step in JOBS['ci-scripts']['steps'] if 'pytest' in step.get('run', '')]
    assert len(runs) == 1 and runs[0].endswith(' .github/scripts ci')


def test_a_page_starts_the_check_of_its_blocks_only_when_it_has_some(tmp_path: Path) -> None:
    graph = repository_graph.Graph(tmp_path, [], {'parts': {'website': {'files': ['website/']}}, 'packages': {}, 'targets': {'blocks': {'reads': ['website'], 'only_with': '```python'}}, 'every_package_uses': []})
    for name, text in {'with': 'a\n```python\n', 'without': 'a\n'}.items():
        (tmp_path / 'website').mkdir(exist_ok=True)
        (tmp_path / f'website/{name}.md').write_text(text, encoding='utf-8')
    chosen = {path: set(graph.select([path]).targets) for path in ('website/with.md', 'website/without.md', 'website/that-is-gone.md', 'website/program.py')}
    assert chosen == {'website/with.md': {'blocks'}, 'website/without.md': set(), 'website/that-is-gone.md': {'blocks'}, 'website/program.py': {'blocks'}}


def steps_of(job: str) -> list[str]:
    return [step.get('if', '') for step in JOBS[job]['steps']]


def test_each_target_of_a_job_has_a_step_that_runs_for_it() -> None:
    """Else a job would start for a target and run nothing of it."""
    by_step = {job for job in DECLARED if any('outputs.targets' in condition for condition in steps_of(job))}
    assert {'unit', 'rust', 'texts', 'outside-crates', 'python-integration'} <= by_step
    for job in DECLARED:
        named = set(re.findall(r"outputs\.targets\), '([^']*)'", ' '.join(steps_of(job))))
        own = repository_graph.targets_of_the_job(GRAPH, job)
        assert named <= own, job
        if job in by_step:
            with_a_command = {name for name in own if 'command' in GRAPH.targets[name]} if job == 'texts' else set[str]()
            assert own <= named | with_a_command, job


def test_a_change_of_the_core_starts_what_is_built_from_it() -> None:
    started = started_by('core/worker/src/worker/claim_pass.rs')
    assert {'core-tests', 'core-tests-build', 'python-integration', 'typescript', 'typescript-e2e', *RUST_CLIENT - {'texts'}} <= started
    assert 'webui' not in started


@pytest.mark.parametrize('path', ['.github/workflows/tests.yml', '.github/scripts/evidence_plan.py', 'a_new_folder/x'])
def test_a_change_of_the_workflow_or_of_an_unknown_file_starts_every_job(path: str) -> None:
    assert started_by(path) == set(DECLARED)


def test_a_file_that_a_job_names_starts_it() -> None:
    tracked = set(subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines())
    assert set(TEXTS) == set(JOBS)
    named = [(job, word) for job in DECLARED for word in sorted({word.removeprefix('./') for word in re.findall(r'[\w./-]+/[\w./-]+', TEXTS[job])} & tracked)]
    assert len(named) > 30
    assert [(job, file) for job, file in named if job not in started_by(file)] == []


def test_a_file_behind_a_link_starts_the_check_of_the_package_that_takes_it() -> None:
    listed = subprocess.run(['git', 'ls-files', '-s'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    links = [line.partition('\t')[2] for line in listed if line.startswith('120000 ')]
    assert 'clients/python/README.md' in links
    for link in links:
        behind = (ROOT / link).resolve().relative_to(ROOT).as_posix()
        assert 'the README of the Python package' in targets_of(behind) and link.startswith('clients/python/'), (link, behind)


def test_each_job_and_each_target_has_its_place() -> None:
    assert set(DECLARED) == set(JOBS) - OF_ANOTHER_SCOPE - NOT_CHOSEN
    core = {f'{package.name}: unit tests' for package in GRAPH.packages.values() if package.folder.split('/')[0] == 'core'}
    covered = set[str]().union(*(core if name == '@core' else {name} for facts in DECLARED.values() for name in facts.get('targets', [])))
    assert covered == set(GRAPH.targets)


def test_a_job_that_makes_something_runs_with_each_job_that_needs_it() -> None:
    needs = {name: {job['needs']} if isinstance(job.get('needs'), str) else set(job.get('needs', [])) for name, job in JOBS.items()}
    del needs['deploy']  # of a push, after the build of the site
    for maker, facts in DECLARED.items():
        assert {name for name, needed in needs.items() if maker in needed} == set(facts.get('builds_for', [])), maker


def test_each_condition_asks_for_its_own_name() -> None:
    for name in DECLARED:
        assert re.findall(r"needs\.(?:scope|choose)\.outputs\.jobs, '([^']*)'", JOBS[name]['if']) == [f',{name},'], name


def test_a_required_check_is_red_when_a_job_before_it_failed() -> None:
    """GitHub counts a job as passed that is left out because a job before it failed, or because the run was cancelled. So a required check
    runs then. Without the choice each of its steps would be left out, so its first step is red."""
    for name in ('unit', 'rust'):
        assert "&& always() && (needs.scope.result != 'success' ||" in JOBS[name]['if'] and 'cancelled()' not in JOBS[name]['if'], name
        first, needed = JOBS[name]['steps'][0], JOBS[name]['needs']
        makers = [needed] if isinstance(needed, str) else needed
        assert first['if'] == 'cancelled() || ' + ' || '.join(f"needs.{maker}.result != 'success'" for maker in makers), name
        assert first['run'].rstrip().endswith('exit 1'), name
    # It reads no list of targets, so it builds the whole site when the choice failed.
    assert "needs.choose.result != 'success' ||" in JOBS['docs-build']['if'] and not any('outputs.targets' in condition for condition in steps_of('docs-build'))


def required_checks() -> list[str]:
    rules = json.loads((ROOT / '.github/rulesets/main-branch.json').read_text(encoding='utf-8'))['rules']
    return [check['context'] for rule in rules if rule['type'] == 'required_status_checks' for check in rule['parameters']['required_status_checks']]


def test_each_required_check_reports_on_every_pull_request_into_main() -> None:
    """GitHub waits without end for a check whose workflow does not start, and a matrix or a `name` gives a job another name."""
    assert len(required_checks()) == 3
    for check in required_checks():
        workflow = next(one for one in (TESTS, DOCS) if check in one['jobs'])
        assert workflow[True]['pull_request'] == {'branches': ['main']}, check
        assert not {'name', 'strategy'} & workflow['jobs'][check].keys(), check


def test_a_push_that_deploys_the_site_builds_it_first() -> None:
    """The `paths` of the push are a second list of what the site is built from, because GitHub reads no other."""
    tracked = subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    for pattern in DOCS[True]['push']['paths']:
        files = [path for path in tracked if path == pattern or pattern.endswith('/**') and path.startswith(pattern.removesuffix('**'))]
        assert files, pattern
        assert [path for path in files if 'docs-build' not in started_by(path)] == [], pattern


def test_the_program_gives_the_line_for_the_workflow() -> None:
    done = subprocess.run([sys.executable, '-I', 'scripts/repository_graph.py', '--every-job'], cwd=ROOT, capture_output=True, text=True, check=True)
    targets, jobs = done.stdout.splitlines()
    assert json.loads(targets.removeprefix('targets=')) == list(GRAPH.targets)
    assert jobs == f'jobs=,{",".join(DECLARED)},'
    none = subprocess.run([sys.executable, '-I', 'scripts/repository_graph.py', '--base', 'HEAD', '--jobs'], cwd=ROOT, capture_output=True, text=True, check=True)
    assert none.stdout == 'targets=[]\njobs=,,\n'


def test_a_pull_request_has_the_reach_of_the_release_run(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """The rules by hand that make a landing short leave targets out, and a pull request has no other run after it."""
    asked: list[repository_graph.Run] = []

    def select(_repository: Path, _base: str, _head: str, run: repository_graph.Run) -> repository_graph.Selection:
        asked.append(run)
        return repository_graph.Selection({'Rust client live tests': 'a path'}, ())

    monkeypatch.setattr(repository_graph, 'select_change', select)
    monkeypatch.setattr(sys, 'argv', ['repository_graph.py', '--base', 'HEAD', '--jobs'])
    assert repository_graph.main() == 0
    assert asked == [repository_graph.Run.RELEASE]
    assert capsys.readouterr().out == 'targets=["Rust client live tests"]\njobs=,rust-e2e,rust-scenarios,rust,\n'


@dataclass(frozen=True, slots=True)
class Pushes:
    """A branch with two merges in a row, of the Rust client and then of a page, and a commit beside it."""

    repository: Path
    first: str
    rust: str
    page: str
    beside: str


@pytest.fixture(scope='module')
def pushes(tmp_path_factory: pytest.TempPathFactory) -> Pushes:
    place = tmp_path_factory.mktemp('pushes')

    def git(*arguments: str) -> str:
        identity = ('-c', 'user.name=test', '-c', 'user.email=test@example.invalid', '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null')
        return subprocess.run(['git', *identity, *arguments], cwd=place, capture_output=True, text=True, check=True).stdout.strip()

    def commit(name: str) -> str:
        with (place / name).open('a', encoding='utf-8') as file:
            file.write('\n')
        git('commit', '-qam', name)
        return git('rev-parse', 'HEAD')

    packed = subprocess.run(['git', 'archive', 'HEAD'], cwd=ROOT, capture_output=True, check=True).stdout
    subprocess.run(['tar', '-x', '-C', str(place)], input=packed, check=True)
    # The programs of this tree, which can have changes that are not committed.
    for name in ('scripts/repository_graph.py', 'scripts/repository_graph.toml', *repository_graph.WORKFLOWS_OF_THE_JOBS):
        shutil.copy(ROOT / name, place / name)
    git('init', '-q')
    git('add', '-A')
    git('commit', '-qm', 'first')
    first = git('rev-parse', 'HEAD')
    beside = commit('Cargo.toml')
    git('checkout', '-q', '--detach', first)
    rust = commit('clients/rust/perennial/src/runs.rs')
    return Pushes(place, first, rust, commit('website/src/content/docs/benchmarks.md'), beside)


def jobs_of_a_push(pushes: Pushes, before: str, after: str) -> set[str]:
    done = subprocess.run(
        [sys.executable, '-I', 'scripts/repository_graph.py', '--jobs-of-a-push-after', before, '--head', after], cwd=pushes.repository, capture_output=True, text=True, check=True
    )
    return set(done.stdout.splitlines()[-1].removeprefix('jobs=').strip(',').split(','))


def test_a_push_starts_the_jobs_of_its_own_files(pushes: Pushes) -> None:
    assert jobs_of_a_push(pushes, pushes.rust, pushes.page) == A_PAGE


def test_a_push_of_two_merges_starts_the_jobs_of_both(pushes: Pushes) -> None:
    assert jobs_of_a_push(pushes, pushes.first, pushes.page) == A_PAGE | RUST_CLIENT


@pytest.mark.parametrize('before', ['0' * 40, '', 'f' * 40, 'HEAD~1', 'beside', 'the head itself'])
def test_a_push_without_a_usable_commit_before_it_starts_every_job(pushes: Pushes, before: str) -> None:
    named = {'beside': pushes.beside, 'the head itself': pushes.page}.get(before, before)
    assert jobs_of_a_push(pushes, named, pushes.page) == set(DECLARED)


def test_the_test_workflow_asks_for_each_event_in_its_own_way() -> None:
    step = next(step for step in JOBS['scope']['steps'] if step.get('id') == 'choose')
    assert step['env']['BEFORE_SHA'] == '${{ github.event.before }}'
    for event, asked in {'pull_request': ['--base', 'the base', '--jobs'], 'push': ['--jobs-of-a-push-after', 'before'], 'merge_group': ['--every-job'], 'workflow_dispatch': ['--every-job']}.items():
        script = re.search(r'case .*?esac', step['run'], re.S)
        assert script
        done = subprocess.run(['bash', '-c', script[0] + "\nprintf '%s\\n' \"${asked[@]}\""], env={'GITHUB_EVENT_NAME': event, 'BASE_SHA': 'the base', 'BEFORE_SHA': 'before'}, capture_output=True, text=True, check=True)
        assert done.stdout.splitlines() == asked, event


def test_the_run_of_a_push_is_not_replaced_by_the_next_one() -> None:
    """Its run has only the jobs of its own files. A cancelled one would leave them untested."""
    assert "${{ github.event_name == 'push' && format('-{0}', github.sha) || '' }}" in TESTS['concurrency']['group']
