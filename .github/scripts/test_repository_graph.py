"""The dependency graph: each file has an owner and a target, and a change of one reaches what depends on it."""

from __future__ import annotations

import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))

import repository_graph  # noqa: E402

GRAPH = repository_graph.read_graph(ROOT)


def generators_of_the_script() -> list[str]:
    parts = subprocess.run(['bash', 'scripts/write_generated_files.sh', '--list'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    always = tomllib.loads((ROOT / 'scripts/generated_files.toml').read_text(encoding='utf-8'))['always']['parts']
    return [part for part in parts if part not in always]


def test_the_rules_fit_the_files_of_the_repository() -> None:
    tracked = subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    assert len(tracked) > 6000
    assert GRAPH.faults(tracked, generators_of_the_script()) == []


def test_a_file_with_no_owner_starts_every_target() -> None:
    chosen = GRAPH.select(['a_new_folder/x'])
    assert chosen.start_everything == ('a_new_folder/x',)
    assert set(chosen.targets) == set(GRAPH.targets)


@pytest.mark.parametrize(
    ('change', 'named'),
    [
        ({'targets': {'a test': {'reads': ['a part that is gone']}}}, 'a part that is gone'),
        ({'targets': {'a test': {}}}, 'a test'),
        ({'targets': {'a test': {'reads': ['texts'], 'in_a_landing': ['texts']}}}, 'a rule by hand without why'),
        ({'packages': {'a-package-that-is-gone': {'uses': ['build']}}}, 'a-package-that-is-gone'),
        ({'parts': {'a part': {'files': ['x/'], 'within': 'a folder that is gone'}}}, 'a folder that is gone'),
    ],
)
def test_a_declared_file_with_a_name_that_leads_nowhere_is_refused(change: dict[str, object], named: str) -> None:
    declared = {**tomllib.loads(repository_graph.DECLARED.read_text(encoding='utf-8')), **change}
    with pytest.raises(repository_graph.GraphRefused, match=named):
        repository_graph.Graph(ROOT, GRAPH.packages.values(), declared)


def test_a_file_that_a_crate_includes_reaches_what_uses_the_crate() -> None:
    assert 'schema' in GRAPH.with_all_uses(['perennial-core-store'])
    assert 'metric-snapshot' in GRAPH.included['perennial-core-telemetry']


def test_a_rule_by_hand_counts_in_a_landing_and_not_in_the_release_run() -> None:
    name = 'the crates outside the workspace'
    assert name not in GRAPH.select(['core/worker/src/worker/claim_pass.rs'], repository_graph.Run.LANDING).targets
    assert name in GRAPH.select(['core/worker/src/worker/claim_pass.rs'], repository_graph.Run.RELEASE).targets
    for target, facts in GRAPH.targets.items():
        if 'in_a_landing' in facts:
            outer = GRAPH.nodes_of(target, repository_graph.Run.RELEASE)
            assert GRAPH.nodes_of(target, repository_graph.Run.LANDING) <= outer | {'rust-scripts', 'perennial-engine:tests', 'perennial-core-derive'}, target


@pytest.mark.parametrize(
    ('path', 'reached', 'not_reached'),
    [
        # A file that only the tests of its crate compile changes no other program.
        ('core/durable/src/durable/step_pool_tests.rs', 'perennial-core-durable: unit tests', 'the catalogs of the clients'),
        ('core/worker/src/worker/claim_pass.rs', 'the outcomes of the wire answers', 'the event fixtures'),
        ('core/worker/src/worker/claim_pass.rs', 'perennial-core: unit tests', 'perennial-core-store: unit tests'),
        ('clients/python/bridge/src/lib.rs', 'perennial-python: unit tests', 'TypeScript unit tests'),
        ('clients/typescript/bridge/src/lib.rs', 'perennial-typescript: unit tests', 'Python live tests'),
        ('clients/python/perennial/core/compile.py', 'Python live tests', 'TypeScript live tests'),
        # The unit tests of Python compare the versions and the error pages of every client.
        ('clients/typescript/perennial/src/index.ts', 'Python unit tests', 'Python live tests'),
        ('core/store/baseline/0001_schema.sql', 'TypeScript live tests', 'the tests of the scripts'),
        # Tests of the core that read a file outside their crate: the queries of the alerts, and the setting that a page and a fixture show.
        ('deploy/prometheus/perennial-alerts.yaml', 'perennial-core-telemetry: unit tests', 'perennial-core: unit tests'),
        ('deploy/prometheus/perennial-alerts.yaml', 'the metric labels and the text fields of the events', 'the snapshot of the metric catalog'),
        ('website/src/content/docs/troubleshooting/pgbouncer.md', 'perennial-core-store: unit tests', 'perennial-core: unit tests'),
        ('website/src/content/docs/troubleshooting/pgbouncer.md', 'the Python tests of the changelog and the pages', 'Python live tests'),
        ('clients/python/tests/fixtures/pgbouncer/pgbouncer-connect-query.ini', 'perennial-core-store: unit tests', 'perennial-core: unit tests'),
        ('clients/python/tests/fixtures/pgbouncer/pgbouncer-connect-query.ini', 'Python live tests', 'TypeScript live tests'),
        # A unit test of the generator reads the version of the package.
        ('clients/typescript/perennial/package.json', 'perennial-typescript-codegen: unit tests', 'perennial-typescript: unit tests'),
        ('website/src/content/docs/workers/heartbeats-recovery.md', 'the unit tests of the fault harness', 'Python live tests'),
        ('website/src/content/docs/concepts/guarantees.md', 'the guarantees page against its evidence', 'the unit tests of the fault harness'),
    ],
)
def test_a_change_reaches_what_depends_on_it(path: str, reached: str, not_reached: str) -> None:
    chosen = GRAPH.select([path]).targets
    assert reached in chosen
    assert not_reached not in chosen


@pytest.mark.parametrize(
    ('client', 'chosen'),
    [
        ('python', {'the generated files', 'the retired public names', 'the files of the Python client', 'first stage: the Python examples of the docs', 'Python unit tests', 'the skill examples of the Python client'}),
        # `config_and_checks.rs` includes a skill file, and docs-check compiles every block.
        ('rust', {'the generated files', 'the retired public names', 'Python unit tests', 'perennial-engine: unit tests', 'the Rust blocks of the docs pages and the skill files'}),
        ('typescript', {'the generated files', 'the retired public names', 'Python unit tests', 'the files of the TypeScript client', 'TypeScript unit tests', 'the skill examples of the TypeScript client'}),
    ],
)
def test_a_skill_file_starts_only_what_reads_it(client: str, chosen: set[str]) -> None:
    """It is a text. So it starts no live suite, and no lint and no generator of the client whose package holds it."""
    assert set(GRAPH.select([f'clients/{client}/perennial/.agents/skills/perennial/tasks.md']).targets) == chosen


def test_a_readme_change_chooses_the_retired_names_check_and_not_the_generated_files() -> None:
    chosen = set(GRAPH.select(['README.md']).targets)
    assert 'the retired public names' in chosen
    assert 'the generated files' not in chosen


@pytest.mark.parametrize(
    ('path', 'chosen'),
    [
        ('clients/python/perennial/core/compile.py', {
            'the files of the Python client', 'the types of the Python client, its tools and its tests', 'the outcomes of the wire answers', 'first stage: kein-slop',
            'first stage: the Python examples of the docs', 'Python unit tests', 'Python live tests', 'the skill examples of the Python client',
        }),
        ('clients/rust/perennial/src/definitions.rs', {
            'the Rust code', 'perennial-engine: unit tests', 'the crates outside the workspace', 'the public enums of the Rust client are exhaustive', 'the Rust client: gen_mirror',
            'Rust client live tests',
        }),
        ('clients/typescript/perennial/src/api/types.ts', {
            'the files of the TypeScript client', 'the types of the TypeScript client, its tests and its examples', 'Oxlint on the TypeScript client, its tests and its examples',
            'TypeScript unit tests', 'TypeScript live tests', 'the skill examples of the TypeScript client',
        }),
    ],
)
def test_a_source_file_of_a_client_still_starts_every_check_of_it(path: str, chosen: set[str]) -> None:
    assert chosen <= set(GRAPH.select([path]).targets)


# These read or list files of every folder, so they say nothing about one reader.
READS_NEARLY_ALL = frozenset({'the generated files'})
# In these folders a path is often only an example. Their tests run in every landing.
RUN_IN_EVERY_LANDING = ('.github/', 'ci/', 'scripts/')
NAMED_AND_NOT_READ = {
    ('clients/python/tests/unit/test_docs_errors_reference.py', 'website/src/content/docs/changelog.md'): 'the search leaves this page out',
    ('clients/typescript/tests/unit/tools/get_docs_output_folder.test.ts', 'website/public/llms.txt'): 'a file of a planted checkout has this name',
}


def test_a_program_that_names_a_page_or_a_deploy_file_is_started_by_it() -> None:
    """A test that reads a file outside its own folder is easy to forget in the rules. So each tracked path of website/ or deploy/ that stands in a
    source file must start a target that the source file starts too."""
    tracked = set(subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines())
    lines = subprocess.run(
        ['git', 'grep', '-noE', r'(website|deploy)/[A-Za-z0-9_./-]+\.[a-z]+', '--', '*.py', '*.rs', '*.ts', ':!website/'], cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout.splitlines()
    named = {(source, path) for source, _line, path in (line.split(':', 2) for line in lines) if path in tracked and not source.startswith(RUN_IN_EVERY_LANDING)}
    assert len(named) > 10
    assert NAMED_AND_NOT_READ.keys() <= named, 'a pair that no source names any more'
    lost = [(source, path) for source, path in sorted(named - NAMED_AND_NOT_READ.keys()) if not (set(GRAPH.select([source]).targets) & set(GRAPH.select([path]).targets)) - READS_NEARLY_ALL]
    assert lost == []


def test_a_module_behind_cfg_test_and_all_below_it_is_a_test_file(tmp_path: Path) -> None:
    for name, text in {
        'lib.rs': '#[cfg(test)]\nmod checks;\nmod shared;\n#[cfg(test)]\n#[path = "odd_name.rs"]\nmod odd;\n', 'checks.rs': 'mod deeper;\nuse crate::shared;\n',
        'checks/deeper.rs': '', 'shared.rs': '', 'odd_name.rs': '', 'in_no_module.rs': '',
    }.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text, encoding='utf-8')
    found = {path.relative_to(tmp_path.resolve()).as_posix() for path in repository_graph.files_of_the_tests(tmp_path.resolve())}
    # A file that the walk does not find counts as production code.
    assert found == {'checks.rs', 'checks/deeper.rs', 'odd_name.rs'}


@pytest.mark.parametrize(
    ('path', 'asked'),
    [
        ('README.md', set()),
        ('.github/scripts/test_run_scopes.py', set()),
        ('CHANGELOG.md', set()),
        ('website/src/content/docs/cli.md', {'the Python examples of the docs'}),
        ('spec/model/catalog.toml', {'the Python surface against the model', 'the Rust surface against the model'}),
        ('faults/tier1/harness/verdicts.py', {'the calls in the fault harness'}),
    ],
)
def test_a_change_asks_for_the_checks_of_the_first_stage_that_read_it(path: str, asked: set[str]) -> None:
    assert {GRAPH.targets[name]['first_stage'] for name in GRAPH.select([path]).targets if 'first_stage' in GRAPH.targets[name]} == asked


# --- A change of made-up trees --------------------------------------------------------------------------------------------------

RULES = '''every_package_uses = []
packages = {}
[parts]
root = { files = ["Cargo.toml", "rust-toolchain.toml", "scripts/"] }
pages = { files = ["pages/"] }
texts = { files = ["README.md"], reaches_no_target = "A text." }
[targets."the program"]
runs = ["upper"]
[targets."the pages"]
reads = ["pages"]
[targets."the workspace"]
reads = ["@workspace", "root"]
'''


def package(name: str, *uses: str) -> dict[str, str]:
    needed = ''.join(f'{one} = {{ path = "../{one}" }}\n' for one in uses)
    return {f'{name}/Cargo.toml': f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2021"\n[dependencies]\n{needed}', f'{name}/src/lib.rs': ''}


class Trees:
    """A repository in which each commit is one whole tree."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.git('init', '-q')

    def git(self, *arguments: str) -> str:
        author = ['-c', 'user.name=test', '-c', 'user.email=test@localhost', '-c', 'commit.gpgsign=false']
        return subprocess.run(['git', *author, *arguments], cwd=self.folder, capture_output=True, text=True, check=True).stdout.strip()

    def commit(self, files: dict[str, str]) -> str:
        for old in self.git('ls-files').splitlines():
            (self.folder / old).unlink()
        members = sorted(path.split('/')[0] for path in files if path.endswith('/Cargo.toml'))
        for path, text in {'Cargo.toml': f'[workspace]\nresolver = "2"\nmembers = {members}\n'.replace("'", '"'), 'scripts/repository_graph.toml': RULES, 'rust-toolchain.toml': (ROOT / 'rust-toolchain.toml').read_text(), **files}.items():
            (self.folder / path).parent.mkdir(parents=True, exist_ok=True)
            (self.folder / path).write_text(text, encoding='utf-8')
        self.git('add', '-A')
        self.git('commit', '-q', '-m', 'a tree')
        return self.git('rev-parse', 'HEAD')


BASE = {**package('lower'), **package('upper', 'lower'), 'pages/one.md': 'one', 'README.md': 'text'}


@pytest.fixture
def trees(tmp_path: Path) -> Trees:
    return Trees(tmp_path)


def chosen_between(trees: Trees, before: dict[str, str], after: dict[str, str]) -> repository_graph.Selection:
    return repository_graph.select_change(trees.folder, trees.commit(before), trees.commit(after))


def test_a_file_added_to_a_known_folder_has_its_owner_at_once(trees: Trees) -> None:
    chosen = chosen_between(trees, BASE, {**BASE, 'pages/deep/two.md': 'two'})
    assert dict(chosen.targets) == {'the pages': 'pages/deep/two.md'}


def test_a_file_that_no_rule_owns_starts_everything_and_the_fault_names_its_rule(trees: Trees) -> None:
    after = {**BASE, 'somewhere/new.txt': 'x'}
    chosen = chosen_between(trees, BASE, after)
    assert chosen.start_everything == ('somewhere/new.txt',)
    assert {'the program', 'the pages', 'the workspace', 'lower: unit tests', 'upper: unit tests'} == set(chosen.targets)
    faults = repository_graph.read_graph(trees.folder).faults(trees.git('ls-files').splitlines())
    assert faults == ['somewhere/new.txt: no rule owns it. Add its folder to a part of repository_graph.toml']


def test_a_removed_file_selects_by_its_owner_in_the_base(trees: Trees) -> None:
    before = {**BASE, 'lower/src/extra.rs': '', 'lower/src/lib.rs': 'mod extra;'}
    chosen = chosen_between(trees, before, {**BASE, 'lower/src/lib.rs': 'mod extra;'})
    assert {'the program', 'lower: unit tests', 'upper: unit tests', 'the workspace'} == set(chosen.targets)


def test_a_removed_crate_still_runs_what_depended_on_it(trees: Trees) -> None:
    after = {path: text for path, text in {**BASE, **package('upper')}.items() if not path.startswith('lower/')}
    chosen = chosen_between(trees, BASE, after)
    assert 'the program' in chosen.targets
    assert chosen.start_everything == ()


def test_a_removed_folder_with_a_rule_leaves_a_stale_rule_that_is_named(trees: Trees) -> None:
    after = {path: text for path, text in BASE.items() if not path.startswith('pages/')}
    assert 'the pages' in chosen_between(trees, BASE, after).targets
    faults = repository_graph.read_graph(trees.folder).faults(trees.git('ls-files').splitlines())
    assert faults == ['[parts.pages] pages/: no file matches it any more. Take it away']


def test_an_added_crate_needs_no_rule(trees: Trees) -> None:
    after = {**BASE, **package('new', 'lower'), **package('upper', 'lower', 'new')}
    chosen = chosen_between(trees, BASE, after)
    assert {'new: unit tests', 'the program', 'the workspace'} <= set(chosen.targets)
    assert chosen.start_everything == ()
    graph = repository_graph.read_graph(trees.folder)
    assert graph.faults(trees.git('ls-files').splitlines()) == []
    assert 'the program' in graph.select(['new/src/lib.rs']).targets


def test_a_renamed_file_selects_by_both_of_its_places(trees: Trees) -> None:
    after = {path: text for path, text in BASE.items() if path != 'pages/one.md'} | {'lower/one.md': 'one', 'pages/two.md': 'two'}
    assert {'the pages', 'the program'} <= set(chosen_between(trees, {**BASE, 'pages/two.md': 'two'}, after).targets)


def test_a_rule_that_names_a_crate_that_is_gone_is_refused(trees: Trees) -> None:
    after = {path: text for path, text in BASE.items() if not path.startswith('upper/')}
    with pytest.raises(repository_graph.GraphRefused, match='upper'):
        chosen_between(trees, BASE, after)


@pytest.mark.parametrize('rules', ['parts = {}\n', RULES.replace('["upper"]', '["a crate that is gone"]')])
def test_a_base_whose_rules_cannot_be_read_gives_the_graph_of_the_head_and_each_removed_file_everything(trees: Trees, rules: str) -> None:
    before = {**BASE, 'pages/two.md': 'two', 'scripts/repository_graph.toml': rules}
    changed = chosen_between(trees, before, {**BASE, 'pages/two.md': 'another', 'scripts/repository_graph.toml': RULES})
    assert set(changed.targets) == {'the pages', 'the workspace'}
    removed = chosen_between(trees, before, {**BASE, 'scripts/repository_graph.toml': RULES})
    assert removed.start_everything == ('pages/two.md',)


def test_a_new_generator_with_no_target_is_named() -> None:
    assert GRAPH.faults([], ['a new generator'])[-1].startswith('a new generator: a generator with no target.')


def test_a_text_that_nothing_reads_starts_nothing(trees: Trees) -> None:
    assert dict(chosen_between(trees, BASE, {**BASE, 'README.md': 'another'}).targets) == {}
