"""When the import of the app raises, `check`, `worker` and `installation reset` write the traceback of the code of the
user before the line `APP_IMPORT_RAISED: <text>`. The text alone is often empty or only a name."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

from perennial.core import cli

_COMMANDS: dict[str, tuple[list[str], list[str], int]] = {
    'check': (['check'], [], cli.EXIT_IMPORT_ERROR),
    'worker': (['worker'], [], cli.WORKER_EXIT_MODULE_IMPORT_FAILED),
    'installation reset': (['installation', 'reset'], ['--current', str(uuid.uuid4())], cli.EXIT_IMPORT_ERROR),
}

_READS_A_MISSING_VARIABLE = """import os


def required(name):
    return os.environ[name]


URL = required('ORDERS_URL_THAT_NOBODY_SETS')
"""


@pytest.fixture
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.syspath_prepend(str(tmp_path))  # pyright: ignore[reportUnknownMemberType]  # SAFETY: `syspath_prepend` of pytest is untyped
    return tmp_path


@pytest.mark.parametrize('command', list(_COMMANDS))
def test_the_traceback_starts_in_the_module_of_the_user_and_stands_before_the_line(
    command: str, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = folder / 'reads_a_missing_variable.py'
    module.write_text(_READS_A_MISSING_VARIABLE, encoding='utf-8')
    before, after, exit_code = _COMMANDS[command]
    assert cli.main([*before, 'reads_a_missing_variable:app', *after]) == exit_code
    lines = capsys.readouterr().err.splitlines()
    assert lines[:2] == ['Traceback (most recent call last):', f'  File "{module}", line 8, in <module>'], lines
    assert f'  File "{module}", line 5, in required' in lines, lines
    assert lines[-2:] == [
        "KeyError: 'ORDERS_URL_THAT_NOBODY_SETS'",
        "APP_IMPORT_RAISED: 'ORDERS_URL_THAT_NOBODY_SETS'",
    ], lines


def test_an_error_with_no_text_is_named_by_its_type_and_its_place(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    module = folder / 'asserts_nothing.py'
    module.write_text('READY = False\nassert READY\n', encoding='utf-8')
    assert cli.main(['worker', 'asserts_nothing:app']) == cli.WORKER_EXIT_MODULE_IMPORT_FAILED
    lines = capsys.readouterr().err.splitlines()
    assert f'  File "{module}", line 2, in <module>' in lines, lines
    assert lines[-2:] == ['AssertionError', 'APP_IMPORT_RAISED: '], lines


def test_a_syntax_error_shows_the_file_and_the_line(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    module = folder / 'does_not_parse.py'
    module.write_text('READY = True\nREADY = = False\n', encoding='utf-8')
    assert cli.main(['check', 'does_not_parse:app']) == cli.EXIT_IMPORT_ERROR
    lines = capsys.readouterr().err.splitlines()
    assert lines[0] == f'  File "{module}", line 2', lines
    assert lines[-2] == 'SyntaxError: invalid syntax' and lines[-1].startswith('APP_IMPORT_RAISED: invalid syntax'), lines
