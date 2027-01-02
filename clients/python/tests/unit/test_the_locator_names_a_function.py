"""A locator can name a function that returns the result of `create`. When `create` refused the app, `check`, `worker` and
`installation reset` print each problem with its place and its fix. No database is needed: none of them opens a connection."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from perennial.core import cli
from perennial.core.worker import LoadedObject, app_of, child_main, load_app_object

_MODULE = """
from datetime import timedelta

import perennial


@perennial.task('locator_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=5), queue=perennial.Queue({queue!r}, priority=1))
async def locator_task(attempt: perennial.AsyncAttempt) -> perennial.TaskResult[int]:
    return perennial.Ok(1)


BUILT = []


def build_app() -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    BUILT.append('once')
    return perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(locator_task,)),
        database=perennial.Database(url='postgresql://nobody@127.0.0.1:1/none'),
    )


def returns_a_number() -> int:
    return 7


async def returns_a_coroutine() -> int:
    return 7


def raises() -> None:
    raise RuntimeError('the function raised')
"""


@pytest.fixture
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.syspath_prepend(str(tmp_path))  # pyright: ignore[reportUnknownMemberType]  # SAFETY: `syspath_prepend` of pytest is untyped
    return tmp_path


def _write(folder: Path, name: str, queue: str) -> None:
    (folder / f'{name}.py').write_text(_MODULE.format(queue=queue), encoding='utf-8')


_COMMANDS: dict[str, tuple[list[str], list[str], int]] = {
    'check': (['check'], [], cli.EXIT_PROBLEMS),
    'check --live': (['check', '--live'], [], cli.EXIT_PROBLEMS),
    'worker': (['worker'], [], WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]),
    'installation reset': (['installation', 'reset'], ['--current', str(uuid.uuid4())], cli.EXIT_PROBLEMS),
}


@pytest.mark.parametrize('command', list(_COMMANDS))
def test_a_refused_app_prints_its_problems(command: str, folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write(folder, 'locator_refused', '')
    before, after, exit_code = _COMMANDS[command]
    assert cli.main([*before, 'locator_refused:build_app', *after]) == exit_code
    captured = capsys.readouterr()
    lines = captured.err.splitlines()
    assert captured.out == '' and lines[0].startswith('[PROBLEM] NAME_INVALID ('), captured
    assert any(line.startswith('  = fix: ') for line in lines), lines
    assert 'APP_IMPORT_RAISED' not in captured.err


def test_the_check_of_a_function_reads_the_app_that_it_created(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write(folder, 'locator_created', 'orders')
    assert cli.main(['check', 'locator_created:build_app']) == cli.EXIT_OK
    assert capsys.readouterr().out.startswith('check passed: 1 definitions, 0 builders\n')


@pytest.mark.parametrize(('function', 'returned'), [('returns_a_number', 'int'), ('returns_a_coroutine', 'a coroutine')])
def test_a_function_that_returns_another_value_is_refused_by_name(
    function: str, returned: str, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _write(folder, 'locator_other_value', 'orders')
    line = (
        f'the function of the locator returned {returned}; '
        'it must return the result of AsyncPerennial.create or Perennial.create\n'
    )
    assert cli.main(['check', f'locator_other_value:{function}']) == cli.EXIT_USAGE_INVALID
    assert capsys.readouterr().err == line
    assert cli.main(['worker', f'locator_other_value:{function}']) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
    assert capsys.readouterr().err == line


def test_a_function_that_raises_is_a_failed_import(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write(folder, 'locator_raises', 'orders')
    assert cli.main(['check', 'locator_raises:raises']) == cli.EXIT_IMPORT_ERROR
    lines = capsys.readouterr().err.splitlines()
    assert lines[-2:] == ['RuntimeError: the function raised', 'APP_IMPORT_RAISED: the function raised'], lines


def test_one_process_calls_the_function_once(folder: Path) -> None:
    _write(folder, 'locator_once', 'orders')
    first = app_of(load_app_object('locator_once:build_app'))
    second = app_of(load_app_object('locator_once:build_app'))
    assert isinstance(first, LoadedObject) and isinstance(second, LoadedObject)
    assert first.value is second.value
    assert load_app_object('locator_once:BUILT') == ['once']


def test_a_child_names_the_problems_of_a_refused_app(folder: Path) -> None:
    _write(folder, 'locator_child', '')
    failed = child_main._app_of_the_child('locator_child:build_app')  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test calls the private loader of a child, because the public entry `main` ends the process
    assert isinstance(failed, child_main.AppFunctionFailed), failed
    assert '1 problem(s)' in str(failed) and 'NAME_INVALID' in str(failed), failed
