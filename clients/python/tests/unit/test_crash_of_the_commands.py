"""`horsies check` and `horsies worker` that an exception stops end with a status of their own (70). 1 is a check that lists
findings only, and a worker that was refused for its settings: a CI job accepts the first, and a supervisor leaves the
second down."""

from __future__ import annotations

import sys
import types

import pytest

import horsies
from horsies.core import cli

_MODULE = 'module_of_a_command_that_crashes'


def _raise(*_given: object, **_named: object) -> None:
    raise RuntimeError('planned')


def _close(_app: horsies.Horsies, *_raised: object) -> None:
    return None


def _with_a_module(monkeypatch: pytest.MonkeyPatch, app: horsies.Definitions | horsies.Horsies) -> None:
    module = types.ModuleType(_MODULE)
    monkeypatch.setattr(module, 'app', app, raising=False)
    monkeypatch.setitem(sys.modules, _MODULE, module)


def test_an_exception_of_the_check_exits_70_with_its_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _with_a_module(monkeypatch, horsies.Definitions())
    monkeypatch.setattr(cli, 'check', _raise)
    assert cli.main(['check', f'{_MODULE}:app']) == cli.EXIT_CHECK_CRASHED == 70
    error = capsys.readouterr().err
    assert error.startswith('Traceback (most recent call last):')
    assert error.endswith('CHECK_CRASHED: RuntimeError: planned\n')


def test_an_exception_of_the_worker_exits_70_with_its_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The app has no core: the command only serves it and closes it.
    _with_a_module(monkeypatch, object.__new__(horsies.Horsies))
    monkeypatch.setattr(horsies.Horsies, 'serve', _raise)
    monkeypatch.setattr(horsies.Horsies, '__exit__', _close)
    assert cli.main(['worker', f'{_MODULE}:app']) == 70
    error = capsys.readouterr().err
    assert error.startswith('Traceback (most recent call last):')
    assert error.endswith('WORKER_CRASHED: RuntimeError: planned\n')
