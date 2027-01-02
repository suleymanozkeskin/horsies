"""A pull request and a push start the jobs of tests.yml and deploy-docs.yml that their changed files need, by the dependency graph."""

from __future__ import annotations

import json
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
    (['CONTRIBUTING.md', 'docs/other.md'], set[str]()),
    (['docs/assets/readme/queue-throughput.png'], {'docs-build'}),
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
    assert targets_of(*paths) == targets


def test_no_text_starts_a_build_of_the_product() -> None:
    """The rule for each page, changelog, README and skill file of the repository, also for one that is added later."""
    tracked = subprocess.run(['git', 'ls-files', '*.md', '*.mdx'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    texts = [path for path in tracked if path.startswith('website/src/content/') or path in ('README.md', 'CHANGELOG.md', 'CONTRIBUTING.md')]
    assert len(texts) > 150
    blocks = {'the Rust blocks of the docs pages and the skill files', 'the TypeScript blocks of the docs pages and the skill files'}
    allowed = {SITE, EXAMPLES, *blocks, *(name for name in DECLARED['texts']['targets'])}
    assert {path: found for path in texts if (found := targets_of(path) - allowed)} == {}
    assert {path: found for path in texts if (found := started_by(path) - {'docs-build', 'texts', 'outside-crates', 'typescript-pages'})} == {}


def test_a_text_check_has_a_command_that_builds_nothing() -> None:
    for name in DECLARED['texts']['targets']:
        if name != EXAMPLES:
            words = ' '.join(repository_graph.command_of(GRAPH.targets[name], GRAPH.declared))
            assert '--no-project' in words or words.startswith('python3 -I '), name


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


def test_a_required_check_runs_when_a_job_before_it_failed() -> None:
    """GitHub counts a job as passed that is left out because a job before it failed."""
    for name in required_checks():
        assert re.search(r"!cancelled\(\) && \(needs\.(scope|choose)\.result != 'success' \|\|", JOBS[name]['if']), name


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


@pytest.mark.parametrize('before', ['0' * 40, '', 'f' * 40, 'HEAD~1', 'beside'])
def test_a_push_without_a_usable_commit_before_it_starts_every_job(pushes: Pushes, before: str) -> None:
    assert jobs_of_a_push(pushes, pushes.beside if before == 'beside' else before, pushes.page) == set(DECLARED)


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
