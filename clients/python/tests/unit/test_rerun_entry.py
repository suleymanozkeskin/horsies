"""The command line of a worker, read as the entry that each child runs again."""

from __future__ import annotations

import json
import os
import pathlib
import sys

import pytest

from perennial.core.worker import import_path
from perennial.core.worker.child_entry import LaunchArguments, launch_arguments, text_of_unrerunnable_entry
from perennial.core.worker.import_path import (
    PathOfTheInterpreter,
    PathOfTheWorker,
    import_path_of_children,
    words_before_the_module,
)
from perennial.core.worker.rerun_entry import (
    EntryNotRerunnable,
    ModuleEntry,
    NotRerunnableEntry,
    ScriptEntry,
    WorkerEntry,
    read_worker_entry,
)


def test_a_script_keeps_its_interpreter_options_and_arguments(tmp_path: pathlib.Path) -> None:
    script = tmp_path / 'serve.py'
    script.write_text('', encoding='utf-8')
    entry = read_worker_entry(['python', '-O', '-X', 'dev', '-Wignore', str(script), '--a', '-m'], interactive=False)
    assert entry == ScriptEntry(('-O', '-X', 'dev', '-Wignore'), str(script), ('--a', '-m'))


@pytest.mark.parametrize(
    ('line', 'expected'),
    [
        (['python', '-m', 'pkg.main', 'x'], ModuleEntry((), 'pkg.main', ('x',))),
        (['python', '-Om', 'pkg.main'], ModuleEntry(('-O',), 'pkg.main', ())),
        (['python', '-X', 'dev', '-mpkg.main', 'a', '-c'], ModuleEntry(('-X', 'dev'), 'pkg.main', ('a', '-c'))),
        (['python', '-Xdev', '--check-hash-based-pycs', 'always', '-m', 'm'], ModuleEntry(('-Xdev', '--check-hash-based-pycs', 'always'), 'm', ())),
    ],
)
def test_a_module_entry_ends_the_interpreter_options(line: list[str], expected: WorkerEntry) -> None:
    assert read_worker_entry(line, interactive=False) == expected


@pytest.mark.parametrize(
    ('line', 'interactive', 'reason'),
    [
        (['python'], True, EntryNotRerunnable.INTERACTIVE_INTERPRETER),
        (['python', '-i', 'x.py'], True, EntryNotRerunnable.INTERACTIVE_INTERPRETER),
        (['python', '-c', 'print(1)'], False, EntryNotRerunnable.COMMAND_TEXT),
        (['python', '-Wignore', '-cprint(1)'], False, EntryNotRerunnable.COMMAND_TEXT),
        (['python', '-'], False, EntryNotRerunnable.SCRIPT_FROM_STDIN),
        (['python'], False, EntryNotRerunnable.ENTRY_MISSING),
        (['python', '-m'], False, EntryNotRerunnable.ENTRY_MISSING),
        (['python', '/nonexistent/serve.py'], False, EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND),
    ],
)
def test_an_entry_that_no_child_can_run_again_names_its_reason(
    line: list[str], interactive: bool, reason: EntryNotRerunnable
) -> None:
    entry = read_worker_entry(line, interactive=interactive)
    assert isinstance(entry, NotRerunnableEntry) and entry.reason is reason


def test_the_child_command_runs_the_launcher_after_the_interpreter_options(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, 'path', [os.getcwd()])
    assert launch_arguments(ModuleEntry(('-O',), 'pkg.main', ('x',))) == LaunchArguments(
        child=['-O', '-m', 'perennial.core.worker.child_launch', 'module', 'pkg.main', 'x'],
        preload=['-O', '-m', 'perennial.core.worker.preload_main', 'module', 'pkg.main', 'x'],
    )
    assert launch_arguments(NotRerunnableEntry(EntryNotRerunnable.COMMAND_TEXT, '-c')) is None


def test_the_two_command_lines_of_a_launch_read_the_import_path_one_time(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[None] = []

    def path_of_the_interpreter(_path: list[str], _known: set[str]) -> PathOfTheInterpreter:
        reads.append(None)
        return PathOfTheInterpreter()

    monkeypatch.setattr(import_path, 'import_path_of_children', path_of_the_interpreter)
    assert launch_arguments(ModuleEntry((), 'pkg.main', ())) is not None
    assert len(reads) == 1


def test_the_path_of_a_worker_that_added_no_folder_is_the_path_of_its_interpreter(tmp_path: pathlib.Path) -> None:
    folder = str(tmp_path)
    assert import_path_of_children([folder, '/nonexistent/python313.zip'], {folder}) == PathOfTheInterpreter()


def test_a_folder_that_the_program_added_gives_its_children_the_whole_path_in_its_order(tmp_path: pathlib.Path) -> None:
    vendor, packages = tmp_path / 'vendor', tmp_path / 'packages'
    vendor.mkdir()
    packages.mkdir()
    found = import_path_of_children([str(vendor), str(packages)], {str(packages.resolve())})
    assert found == PathOfTheWorker((str(vendor), str(packages)))


def test_the_command_of_a_child_with_an_added_folder_runs_the_start_file_with_the_path(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, 'path', [str(tmp_path), *sys.path])
    start_file, path_text = words_before_the_module()
    assert pathlib.Path(start_file).is_file()
    assert str(tmp_path) in json.loads(path_text)


def test_a_folder_of_a_path_file_is_a_folder_of_the_interpreter(tmp_path: pathlib.Path) -> None:
    (tmp_path / 'editable.pth').write_text('# a comment\nimport sys\n/srv/project\n', encoding='utf-8')
    # SAFETY: the test pins a private name of the library; no public name exposes it
    assert import_path._folders_of_path_files(str(tmp_path)) == ['/srv/project']  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize('reason', list(EntryNotRerunnable))
def test_the_text_of_a_refused_entry_gives_the_repair_of_its_own_cause(reason: EntryNotRerunnable) -> None:
    text = text_of_unrerunnable_entry(reason, 'serve.py')
    assert text.startswith(f'{reason.value}: ')
    assert ('Keep the file' in text) == (reason is EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND)
    assert ('Start the worker from a script file' in text) == (reason is not EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND)
