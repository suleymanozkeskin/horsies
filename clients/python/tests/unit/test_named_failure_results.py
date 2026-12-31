"""Functions that report a failure as a named result: each cause is a value that the caller can read."""

from __future__ import annotations

import importlib
import os
import socket
import subprocess
from collections.abc import Buffer, Iterator
from pathlib import Path
from types import ModuleType

import pytest
from opentelemetry import metrics, propagate, trace

from perennial.core import docs_fetcher
from perennial.core.worker import child_launch, child_main
from perennial.core.docs_fetcher import GitReady, GitUnavailable
# SAFETY: the tests pin the private result contracts of these functions; no public name exposes them
from perennial.core.docs_fetcher import _probe_git  # pyright: ignore[reportPrivateUsage]
from perennial.core.worker.arguments import BadArguments
from perennial.core.worker.child_entry import MODULE_KIND, SCRIPT_KIND, ChildStart
from perennial.core.telemetry import _OpenTelemetryModules, _OpenTelemetryNotInstalled, _active_trace, _load_opentelemetry  # pyright: ignore[reportPrivateUsage]  # SAFETY: the tests pin the private result contract; no public name exposes it
# SAFETY: the tests pin the private result contracts of these functions; no public name exposes them
from perennial.core.worker.child_launch import _read_child_words  # pyright: ignore[reportPrivateUsage]
from perennial.core.worker.child_main import ShortWrite
# SAFETY: the tests pin the private result contracts of these functions; no public name exposes them
from perennial.core.worker.child_main import _write_frame  # pyright: ignore[reportPrivateUsage]


def _git_is_installed(_name: str) -> str:
    return '/usr/bin/git'


def _git_is_missing(_name: str) -> None:
    return None


def _git_answers_ok(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
    return subprocess.CompletedProcess([], 0)


def _git_answers_129(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
    return subprocess.CompletedProcess([], 129)


def _write_frame_fails(_fd: int, _frame: bytes) -> OSError:
    return OSError('broken pipe')


def _write_frame_short(_fd: int, _frame: bytes) -> ShortWrite:
    return ShortWrite(written=2, total=5)


def _write_frame_works(_fd: int, _frame: bytes) -> None:
    return None


def _do_nothing() -> None:
    return None


def _probe_says_no_git() -> GitUnavailable:
    return GitUnavailable('git is not installed')


def _tarball_gives_three_files(_path: Path, _ref: docs_fetcher.DocsRef) -> int:
    return 3


# --- docs_fetcher: the probe of git


def test_probe_git_is_ready_when_sparse_checkout_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(docs_fetcher.shutil, 'which', _git_is_installed)
    monkeypatch.setattr(
        docs_fetcher.subprocess, 'run', _git_answers_ok
    )

    assert _probe_git() == GitReady()


def test_probe_git_names_a_missing_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(docs_fetcher.shutil, 'which', _git_is_missing)

    assert _probe_git() == GitUnavailable('git is not installed')


def test_probe_git_names_a_nonzero_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(docs_fetcher.shutil, 'which', _git_is_installed)
    monkeypatch.setattr(
        docs_fetcher.subprocess, 'run', _git_answers_129
    )

    probe = _probe_git()

    assert probe == GitUnavailable('git sparse-checkout --help exited with 129')


def test_probe_git_names_a_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    def timed_out(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
        raise subprocess.TimeoutExpired('git', 10)

    monkeypatch.setattr(docs_fetcher.shutil, 'which', _git_is_installed)
    monkeypatch.setattr(docs_fetcher.subprocess, 'run', timed_out)

    probe = _probe_git()

    assert probe == GitUnavailable('git did not answer in 10 seconds')


def test_probe_git_names_an_os_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def cannot_start(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
        raise PermissionError('denied')

    monkeypatch.setattr(docs_fetcher.shutil, 'which', _git_is_installed)
    monkeypatch.setattr(docs_fetcher.subprocess, 'run', cannot_start)

    probe = _probe_git()

    assert probe == GitUnavailable('git could not be started: denied')


# --- child_launch: the words of a child


def test_child_words_of_a_script_give_the_target_and_the_start() -> None:
    parsed = _read_child_words([SCRIPT_KIND, '/app/run.py', '--flag', '4', '123'])

    assert parsed == (SCRIPT_KIND, '/app/run.py', ['--flag'], ChildStart(socket_fd=4, worker_pid=123))


def test_child_words_of_a_module_give_the_target_and_the_start() -> None:
    parsed = _read_child_words([MODULE_KIND, 'pkg.main', '4', '123'])

    assert parsed == (MODULE_KIND, 'pkg.main', [], ChildStart(socket_fd=4, worker_pid=123))


@pytest.mark.parametrize(
    'words',
    [
        pytest.param([SCRIPT_KIND, '/app/run.py', '4'], id='too_few_words'),
        pytest.param(['other', '/app/run.py', '4', '123'], id='unknown_kind'),
        pytest.param([SCRIPT_KIND, '/app/run.py', 'four', '123'], id='fd_not_a_number'),
        pytest.param([SCRIPT_KIND, '/app/run.py', '-1', '123'], id='negative_fd'),
        pytest.param([SCRIPT_KIND, '/app/run.py', '4', '0'], id='worker_pid_zero'),
    ],
)
def test_child_words_that_no_child_can_use_name_what_was_wrong(words: list[str]) -> None:
    parsed = _read_child_words(words)

    assert isinstance(parsed, BadArguments)
    assert parsed.cause != ''


# --- telemetry: OpenTelemetry that cannot be imported


@pytest.fixture
def opentelemetry_not_looked_up() -> Iterator[None]:
    """The process has not looked for OpenTelemetry yet, and the answer of the test does not stay after it."""
    _load_opentelemetry.cache_clear()
    yield
    _load_opentelemetry.cache_clear()


@pytest.mark.usefixtures('opentelemetry_not_looked_up')
def test_load_opentelemetry_names_an_import_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def cannot_import(name: str) -> ModuleType:
        raise ImportError(f'no module named {name}')

    monkeypatch.setattr(importlib, 'import_module', cannot_import)

    assert _load_opentelemetry() == _OpenTelemetryNotInstalled('no module named opentelemetry.trace')


@pytest.mark.usefixtures('opentelemetry_not_looked_up')
def test_active_trace_is_none_when_opentelemetry_cannot_be_imported(monkeypatch: pytest.MonkeyPatch) -> None:
    def cannot_import(name: str) -> ModuleType:
        raise ImportError(f'no module named {name}')

    monkeypatch.setattr(importlib, 'import_module', cannot_import)

    assert _active_trace() is None


@pytest.mark.usefixtures('opentelemetry_not_looked_up')
def test_load_opentelemetry_gives_the_modules_that_a_send_reads() -> None:
    loaded = _load_opentelemetry()

    assert loaded == _OpenTelemetryModules(trace=trace, propagate=propagate, metrics=metrics)


# --- child_main: the best-effort write of the boot failure frame


def test_write_frame_gives_none_when_every_byte_is_written() -> None:
    reader, writer = socket.socketpair()
    with reader, writer:
        failure = _write_frame(writer.fileno(), b'frame')

        assert failure is None
        assert reader.recv(16) == b'frame'


def test_write_frame_gives_short_write_when_os_write_gives_zero_before_the_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answers = iter((2, 0))

    def partial_then_zero(_fd: int, _data: Buffer) -> int:
        return next(answers)

    monkeypatch.setattr(child_main.os, 'write', partial_then_zero)

    failure = _write_frame(3, b'frame')

    assert failure == ShortWrite(written=2, total=5)


def test_write_frame_gives_the_os_error_of_a_closed_descriptor() -> None:
    reader, writer = socket.socketpair()
    descriptor = writer.detach()
    reader.close()
    socket.socket(fileno=descriptor).close()

    failure = _write_frame(descriptor, b'frame')

    assert isinstance(failure, OSError)


# --- the stderr lines of the failures that a caller cannot branch on


class _ProcessExit(Exception):
    """Stands in for the end of the process in a test."""


def _exit_by_exception(code: int) -> None:
    raise _ProcessExit(code)


def test_a_failed_write_of_the_boot_failed_frame_writes_one_stderr_line_and_still_exits(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(child_main, '_write_frame', _write_frame_fails)
    monkeypatch.setattr(os, '_exit', _exit_by_exception)

    with pytest.raises(_ProcessExit):
        child_main.report_boot_failure(3, RuntimeError('boom'), 'TASK_LOOP_CREATE_FAILED')

    assert capsys.readouterr().err == 'perennial child: cannot write the boot_failed frame: broken pipe\n'


def test_a_short_write_of_the_boot_failed_frame_writes_one_stderr_line_and_still_exits(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(child_main, '_write_frame', _write_frame_short)
    monkeypatch.setattr(os, '_exit', _exit_by_exception)

    with pytest.raises(_ProcessExit):
        child_main.report_boot_failure(3, RuntimeError('boom'), 'TASK_LOOP_CREATE_FAILED')

    assert capsys.readouterr().err == 'perennial child: short write of the boot_failed frame: wrote 2 of 5 bytes\n'


def test_a_written_boot_failed_frame_writes_nothing_on_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(child_main, '_write_frame', _write_frame_works)
    monkeypatch.setattr(os, '_exit', _exit_by_exception)

    with pytest.raises(_ProcessExit):
        child_main.report_boot_failure(3, RuntimeError('boom'), 'TASK_LOOP_CREATE_FAILED')

    assert capsys.readouterr().err == ''


def test_the_report_of_a_failed_boot_gives_the_name_and_the_text_of_the_error_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    given: list[tuple[str, str | None, str, str]] = []

    def encode(cause: str, errno: str | None, error_name: str, detail: str) -> bytes:
        given.append((cause, errno, error_name, detail))
        return b''

    monkeypatch.setattr('perennial._core.encode_boot_failed_frame', encode, raising=False)
    monkeypatch.setattr(child_main, '_write_frame', _write_frame_works)
    monkeypatch.setattr(os, '_exit', _exit_by_exception)

    with pytest.raises(_ProcessExit):
        child_main.report_boot_failure(3, ImportError('no module in /srv/\udcff'), 'APP_LOAD_FAILED')

    # The worker writes `ImportError: no module in ...`.
    assert given == [('APP_LOAD_FAILED', None, 'ImportError', 'no module in /srv/\\udcff')]


def test_child_launch_with_bad_words_writes_the_bad_arguments_line_of_child_main_and_exits(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(child_launch, 'install_child_signal_handlers', _do_nothing)
    monkeypatch.setattr(os, '_exit', _exit_by_exception)

    with pytest.raises(_ProcessExit):
        child_launch.main(['script', '/app/run.py', 'four', '123'])

    assert capsys.readouterr().err == (
        "perennial child: bad arguments: the socket fd and the worker pid must be integers, got 'four' and '123'\n"
    )


def test_a_docs_fetch_without_git_writes_one_line_naming_the_git_cause_and_takes_the_tarball(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.setattr(docs_fetcher, '_probe_git', _probe_says_no_git)
    monkeypatch.setattr(docs_fetcher, '_fetch_via_tarball', _tarball_gives_three_files)

    count = docs_fetcher.fetch_docs(ref=docs_fetcher.MainBranch(), output_dir=str(tmp_path / 'docs'))

    assert count == 3
    assert (
        'Git cannot give the docs (git is not installed), falling back to tarball...\n' in capsys.readouterr().err
    )
