"""The import path of a child process, for a worker whose program changed `sys.path`.

A child is a new interpreter. It finds the packages that its interpreter finds: the standard library, the site-packages,
the folders of the `.pth` files there, and `PYTHONPATH`, which it inherits. A program can add more: a `vendor` folder, or the
folders of an application archive. When `perennial` itself is in such a folder, `python -m perennial...` finds no module.

So the worker compares its path with the path of a new interpreter. With nothing added, the command line of a child is
`python -m <module> ...`. Else it runs `start_with_import_path.py` by its file path, and that file takes over the path of
the worker before it runs the same module.
"""

from __future__ import annotations

import json
import os
import site
import sys
import sysconfig
from collections.abc import Sequence, Set as AbstractSet
from dataclasses import dataclass
from pathlib import Path
from typing import Final, final

from perennial.core.settings import python_path_of_the_environment
from perennial.core.worker.rerun_entry import ScriptEntry, read_worker_entry

START_FILE: Final[Path] = Path(__file__).with_name('start_with_import_path.py')


@final
@dataclass(frozen=True, slots=True)
class PathOfTheInterpreter:
    """A new interpreter with the same options finds every folder of the worker."""


@final
@dataclass(frozen=True, slots=True)
class PathOfTheWorker:
    """The program of the worker added folders. `entries` is its whole import path, in its order."""

    entries: tuple[str, ...]


type ImportPathOfChildren = PathOfTheInterpreter | PathOfTheWorker


def _real(entry: str) -> str:
    return os.path.realpath(entry or os.curdir)


def _folders_of_path_files(site_folder: str) -> list[str]:
    """The folders that the `.pth` files of `site_folder` add. A file that does not read adds none: `site` passes over it
    too. Effects: file reads only."""
    found: list[str] = []
    try:
        path_files = sorted(Path(site_folder).glob('*.pth'))
    except OSError:
        return found
    for path_file in path_files:
        try:
            lines = path_file.read_text(encoding='utf-8-sig').splitlines()
        # kein-slop: ignore[no-swallowed-failure] -- a file that does not read adds no folder: `site` passes over it too
        except (OSError, UnicodeDecodeError):
            continue
        found.extend(
            os.path.join(site_folder, line.strip())
            for line in lines
            if line.strip() and not line.startswith(('#', 'import ', 'import\t'))
        )
    return found


def _path_of_a_new_interpreter() -> set[str]:
    """The folders, with links followed, that a new interpreter with the options of this one has in `sys.path`, and the
    first entry that Python gave this process for its program. Effects: file reads only."""
    paths = [sysconfig.get_path('stdlib'), sysconfig.get_path('platstdlib')]
    known = [folder for folder in paths if folder]
    known.extend(os.path.join(folder, 'lib-dynload') for folder in paths if folder)
    version = f'{sys.version_info.major}{sys.version_info.minor}'
    known.extend(os.path.join(prefix, sys.platlibdir, f'python{version}.zip') for prefix in (sys.base_prefix, sys.base_exec_prefix))
    if not sys.flags.ignore_environment:
        known.extend(python_path_of_the_environment())
    if not sys.flags.no_site:
        site_folders = [*site.getsitepackages(), *([site.getusersitepackages()] if site.ENABLE_USER_SITE else [])]
        known.extend(site_folders)
        for folder in site_folders:
            known.extend(_folders_of_path_files(folder))
    if not sys.flags.safe_path:
        known.append(os.getcwd())
        entry = read_worker_entry(list(sys.orig_argv), interactive=False)
        if isinstance(entry, ScriptEntry):
            known.append(os.path.dirname(os.path.realpath(entry.path)))
    return {_real(folder) for folder in known}


def import_path_of_children(worker_path: Sequence[str], new_interpreter: AbstractSet[str]) -> ImportPathOfChildren:
    """What a child takes as its import path, from `worker_path` (`sys.path` of the worker) and the real folders that a new
    interpreter has. An entry that names no file and no folder finds no module, so it does not count. Effects: file reads
    only."""
    added = [entry for entry in worker_path if _real(entry) not in new_interpreter and os.path.exists(entry or os.curdir)]
    if not added:
        return PathOfTheInterpreter()
    return PathOfTheWorker(tuple(os.path.abspath(entry or os.curdir) for entry in worker_path))


def words_before_the_module() -> tuple[str, ...]:
    """The words between the interpreter options and the name of a module of Perennial that a child of this process runs.
    Effects: file reads only. They are the same for each module, so a caller asks once."""
    match import_path_of_children(sys.path, _path_of_a_new_interpreter()):
        case PathOfTheInterpreter():
            return ('-m',)
        case PathOfTheWorker(entries=entries):
            return (str(START_FILE), json.dumps(entries))
