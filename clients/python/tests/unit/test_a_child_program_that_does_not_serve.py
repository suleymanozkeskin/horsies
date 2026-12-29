"""A child that runs the program of its worker again, and a program that ends another way than with `app.serve()`: the
worker gets the error of a program that raised before it served, and nothing is written on a socket that the core owns."""

from __future__ import annotations

import os
import pathlib
import sys
from typing import NoReturn

import pytest

import perennial._core as _core
from perennial.core.worker import child_entry, child_launch

_SOCKET_FD = 9


class _ChildEnded(Exception):
    """Stands in for the end of the process: `(exit code,)`."""


class _FailureReported(Exception):
    """Stands in for the `boot_failed` frame and the end of the process: `(socket descriptor, error, cause)`."""


def _end_child(exit_code: int) -> NoReturn:
    raise _ChildEnded(exit_code)


def _report_boot_failure(socket_fd: int, error: BaseException, repeating: str) -> NoReturn:
    raise _FailureReported(socket_fd, error, repeating)


@pytest.fixture(autouse=True)
def child_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """The process state that a child changes, restored after the test, and the two ends of the process as exceptions."""
    monkeypatch.setattr(sys, 'argv', list(sys.argv))
    monkeypatch.setattr(sys, 'path', [os.getcwd(), *sys.path])
    monkeypatch.setattr(child_entry, '_child_start', None)
    monkeypatch.setattr(child_entry, '_child_host_started', False)
    monkeypatch.setattr(child_launch, 'install_child_signal_handlers', lambda: None)
    monkeypatch.setattr(child_launch, 'end_child', _end_child)
    monkeypatch.setattr(child_launch, 'report_boot_failure', _report_boot_failure)


def _run(tmp_path: pathlib.Path, program: str) -> None:
    script = tmp_path / 'worker.py'
    script.write_text(program, encoding='utf-8')
    child_launch.main(['script', str(script), str(_SOCKET_FD), str(os.getpid())])


def test_the_worker_gets_the_error_of_a_program_that_raised_before_it_served(
    tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(_FailureReported) as reported:
        _run(tmp_path, "raise ImportError('no module of the new release')\n")
    socket_fd, error, cause = reported.value.args
    assert (socket_fd, cause) == (_SOCKET_FD, 'APP_LOAD_FAILED')
    assert isinstance(error, ImportError) and str(error) == 'no module of the new release'
    assert 'the program raised before app.serve()' in capsys.readouterr().err


@pytest.mark.parametrize('program', ['pass\n', 'raise SystemExit(0)\n'], ids=['end_of_the_script', 'exit_request'])
def test_a_program_that_ends_before_it_served_ends_the_child_with_the_boot_failed_code(
    tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str], program: str
) -> None:
    with pytest.raises(_ChildEnded) as ended:
        _run(tmp_path, program)
    assert ended.value.args == (_core.protocol_numbers().boot_failed_exit_code,)
    assert 'the program ended before app.serve()' in capsys.readouterr().err


def test_a_program_that_raises_beside_its_serve_writes_no_frame_on_the_socket_of_the_core(
    tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(child_entry, '_child_host_started', True)
    with pytest.raises(_ChildEnded):
        _run(tmp_path, "raise RuntimeError('the web server of the program failed')\n")
    assert 'the program raised beside app.serve()' in capsys.readouterr().err
