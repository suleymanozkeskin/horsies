"""`perennial check` and `perennial worker` that an exception stops end with a status of their own (70). 1 is a check that lists
findings only, and a worker that was refused for its settings: a CI job accepts the first, and a supervisor leaves the
second down."""

from __future__ import annotations

import sys
import types

import pytest

import perennial
import perennial._core as _core
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from perennial.core import cli

_MODULE = 'module_of_a_command_that_crashes'


def _raise(*_given: object, **_named: object) -> None:
    raise RuntimeError('planned')


def _close(_app: perennial.Perennial, *_raised: object) -> None:
    return None


def _with_a_module(monkeypatch: pytest.MonkeyPatch, app: perennial.Definitions | perennial.Perennial) -> None:
    module = types.ModuleType(_MODULE)
    monkeypatch.setattr(module, 'app', app, raising=False)
    monkeypatch.setitem(sys.modules, _MODULE, module)


def test_an_exception_of_the_check_exits_70_with_its_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _with_a_module(monkeypatch, perennial.Definitions())
    monkeypatch.setattr(cli, 'check', _raise)
    assert cli.main(['check', f'{_MODULE}:app']) == cli.EXIT_CHECK_CRASHED == 70
    error = capsys.readouterr().err
    assert error.startswith('Traceback (most recent call last):')
    assert error.endswith('CHECK_CRASHED: RuntimeError: planned\n')


def test_an_exception_of_the_worker_exits_70_with_its_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The app has no core: the command only serves it and closes it.
    _with_a_module(monkeypatch, object.__new__(perennial.Perennial))
    monkeypatch.setattr(perennial.Perennial, 'serve', _raise)
    monkeypatch.setattr(perennial.Perennial, '__exit__', _close)
    assert cli.main(['worker', f'{_MODULE}:app']) == 70
    error = capsys.readouterr().err
    assert error.startswith('Traceback (most recent call last):')
    assert error.endswith('WORKER_DEFECT: RuntimeError: planned\n')


def test_the_status_of_a_worker_that_a_defect_ended_is_the_one_of_the_core() -> None:
    # The core's table names it (`WorkerExitCode::WorkerDefect`); before, the client wrote 70 itself.
    assert WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.WORKER_DEFECT] == _core.worker_exit_code_named('WORKER_DEFECT') == 70
    with pytest.raises(ValueError, match="unknown worker exit code 'DEFECT'"):
        _core.worker_exit_code_named('DEFECT')
