"""The command line of a worker, read as the entry that each child runs again."""

from __future__ import annotations

import pathlib

import pytest

from horsies.core.worker.child_entry import child_launch_arguments
from horsies.core.worker.rerun_entry import (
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


def test_the_child_command_runs_the_launcher_after_the_interpreter_options() -> None:
    assert child_launch_arguments(ModuleEntry(('-O',), 'pkg.main', ('x',))) == [
        '-O', '-m', 'horsies.core.worker.child_launch', 'module', 'pkg.main', 'x',
    ]
    assert child_launch_arguments(NotRerunnableEntry(EntryNotRerunnable.COMMAND_TEXT, '-c')) is None
