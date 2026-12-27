"""The two scripts that copy a file of the API model write into the repository that holds the script, wherever they start."""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
STALE = '# stale\n'


@dataclass(frozen=True, slots=True)
class Sync:
    script: str
    sources: tuple[str, ...]
    target: str


CODE_SETS = Sync(
    'scripts/sync_model_code_sets.sh',
    ('spec/model/generated/code-sets.toml', 'spec/model/catalog.toml'),
    'core/tests/fixtures/model/code-sets.toml',
)
REASON_CATALOGS = Sync(
    'scripts/sync_model_reason_catalogs.sh',
    ('spec/model/catalog.toml',),
    'clients/typescript/codegen/model/reason-catalogs.toml',
)
EACH_SYNC = pytest.mark.parametrize('sync', [CODE_SETS, REASON_CATALOGS], ids=lambda sync: Path(sync.script).stem)


def copy_of_the_tree(folder: Path, sync: Sync) -> Path:
    """A tree with the script, its sources and a stale target, and with no .git."""
    for name in (sync.script, *sync.sources):
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY / name, folder / name)
    (folder / sync.target).parent.mkdir(parents=True, exist_ok=True)
    (folder / sync.target).write_text(STALE, encoding='utf-8')
    return folder


def run(sync: Sync, tree: Path, started_in: Path, *arguments: str) -> None:
    environment = {name: value for name, value in os.environ.items() if not name.startswith('GIT_')}
    subprocess.run([str(tree / sync.script), *arguments], cwd=started_in, env=environment, check=True, capture_output=True)


def text_of(folder: Path, name: str) -> str:
    return (folder / name).read_text(encoding='utf-8')


@EACH_SYNC
def test_a_copy_with_no_git_repository_is_written(tmp_path: Path, sync: Sync) -> None:
    tree = copy_of_the_tree(tmp_path, sync)
    run(sync, tree, tree)
    assert text_of(tree, sync.target) == text_of(REPOSITORY, sync.target)


@EACH_SYNC
def test_a_copy_inside_another_repository_writes_nothing_there(tmp_path: Path, sync: Sync) -> None:
    subprocess.run(['git', 'init', '-q', str(tmp_path)], check=True)
    copy_of_the_tree(tmp_path, sync)
    tree = copy_of_the_tree(tmp_path / 'copy', sync)
    run(sync, tree, tree)
    assert text_of(tree, sync.target) == text_of(REPOSITORY, sync.target)
    assert text_of(tmp_path, sync.target) == STALE


@EACH_SYNC
def test_a_start_from_another_repository_writes_nothing_there(tmp_path: Path, sync: Sync) -> None:
    other = copy_of_the_tree(tmp_path / 'other', sync)
    subprocess.run(['git', 'init', '-q', str(other)], check=True)
    tree = copy_of_the_tree(tmp_path / 'tree', sync)
    run(sync, tree, other)
    assert text_of(tree, sync.target) == text_of(REPOSITORY, sync.target)
    assert text_of(other, sync.target) == STALE


def test_the_code_sets_go_to_a_target_that_the_caller_names(tmp_path: Path) -> None:
    tree = copy_of_the_tree(tmp_path / 'tree', CODE_SETS)
    target = tmp_path / 'copy.toml'
    run(CODE_SETS, tree, tree, *CODE_SETS.sources, str(target))
    assert target.read_text(encoding='utf-8') == text_of(REPOSITORY, CODE_SETS.target)
    assert text_of(tree, CODE_SETS.target) == STALE
