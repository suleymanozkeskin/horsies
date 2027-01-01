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


def test_each_tracked_file_has_an_owner_and_reaches_a_target_or_gives_a_reason() -> None:
    tracked = subprocess.run(['git', 'ls-files'], cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    assert len(tracked) > 6000
    assert [path for path in tracked if GRAPH.select([path]).start_everything] == []


def test_a_file_with_no_owner_starts_every_target() -> None:
    chosen = GRAPH.select(['a_new_folder/x'])
    assert chosen.start_everything == ('a_new_folder/x',)
    assert set(chosen.targets) == set(GRAPH.targets)


@pytest.mark.parametrize(
    ('change', 'named'),
    [
        ({'targets': {'a test': {'reads': ['a part that is gone']}}}, 'a part that is gone'),
        ({'targets': {'a test': {}}}, 'a test'),
        ({'targets': {'a test': {'reads': ['texts'], 'in_a_landing': ['texts']}}}, 'in_a_landing without why'),
        ({'packages': {'a-package-that-is-gone': {'uses': ['build']}}}, 'a-package-that-is-gone'),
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
    ],
)
def test_a_change_reaches_what_depends_on_it(path: str, reached: str, not_reached: str) -> None:
    chosen = GRAPH.select([path]).targets
    assert reached in chosen
    assert not_reached not in chosen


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
