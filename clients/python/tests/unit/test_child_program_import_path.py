"""The import path of a child that runs the program of its worker again: it is the import path of the worker, so a
module resolves in the child as in the worker."""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import zipfile
from typing import cast

import pytest

PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_PRINT_PATH = 'import json, sys\nprint(json.dumps(sys.path), flush=True)\n'


def _import_path(command: list[str], *, cwd: pathlib.Path) -> list[str]:
    """`sys.path` of the program that `command` runs in the folder `cwd`, with every link followed."""
    env = dict(os.environ, PYTHONPATH=str(PY_ROOT), PYTHONDONTWRITEBYTECODE='1')
    env.pop('PYTHONSAFEPATH', None)
    done = subprocess.run([sys.executable, *command], cwd=cwd, env=env, capture_output=True, text=True, timeout=60, check=False)
    assert done.stdout.strip(), (done.returncode, done.stderr)
    # SAFETY: the program prints `sys.path`, a list of texts.
    return [os.path.realpath(entry) for entry in cast('list[str]', json.loads(done.stdout))]


def _in_a_child(options: list[str], kind: str, target: str) -> list[str]:
    return [*options, '-m', 'perennial.core.worker.child_launch', kind, target, '3', str(os.getpid())]


@pytest.fixture
def folders(tmp_path: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path]:
    """`(program folder, current folder)`: the program is a script, a link to it, a folder and an archive with a
    `__main__` module, and a module of the current folder."""
    program, current = tmp_path / 'program', tmp_path / 'current'
    (program / 'as_folder').mkdir(parents=True)
    current.mkdir()
    (program / 'worker.py').write_text(_PRINT_PATH, encoding='utf-8')
    (program / 'as_folder' / '__main__.py').write_text(_PRINT_PATH, encoding='utf-8')
    with zipfile.ZipFile(program / 'as_archive.zip', 'w') as archive:
        archive.writestr('__main__.py', _PRINT_PATH)
    links = tmp_path / 'links'
    links.mkdir()
    (links / 'worker').symlink_to(program / 'worker.py')
    (current / 'worker_module.py').write_text(_PRINT_PATH, encoding='utf-8')
    return program, current


@pytest.mark.parametrize('options', [[], ['-P']], ids=['default', 'safe_path'])
@pytest.mark.parametrize('name', ['worker.py', '../links/worker', 'as_folder', 'as_archive.zip'])
def test_a_child_that_runs_a_script_again_has_the_import_path_of_its_worker(
    folders: tuple[pathlib.Path, pathlib.Path], name: str, options: list[str]
) -> None:
    program, current = folders
    target = os.path.abspath(program / name)
    assert _import_path(_in_a_child(options, 'script', target), cwd=current) == _import_path([*options, target], cwd=current)


def test_a_child_that_runs_a_module_again_has_the_import_path_of_its_worker(
    folders: tuple[pathlib.Path, pathlib.Path],
) -> None:
    _, current = folders
    in_the_child = _import_path(_in_a_child([], 'module', 'worker_module'), cwd=current)
    assert in_the_child == _import_path(['-m', 'worker_module'], cwd=current)


def test_a_child_on_the_safe_path_does_not_find_a_module_of_the_current_folder_that_its_worker_does_not_find(
    folders: tuple[pathlib.Path, pathlib.Path],
) -> None:
    _, current = folders
    for command in (['-P', '-m', 'worker_module'], _in_a_child(['-P'], 'module', 'worker_module')):
        with pytest.raises(AssertionError, match='worker_module'):
            _import_path(command, cwd=current)
