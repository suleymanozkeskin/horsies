"""The preload process of a Linux worker (`perennial.core.worker.preload_main`): its command line, the states from which it
refuses to fork, and the children that it forks.

The program runs as a real process and this test process is its worker: it holds the subreaper flag, so each child gets
it as its parent. The children run a script that writes what it sees, so no database is needed.
"""

from __future__ import annotations

import contextlib
import ctypes
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import textwrap
import time
from collections.abc import Generator
from dataclasses import dataclass
from typing import IO, Final

import pytest

import perennial._core as _core
from perennial.core.settings import APP_LOCATOR_VARIABLE
from perennial.core.worker import preload_main
from perennial.core.worker.arguments import BadArguments
from perennial.core.worker.preload_main import LocatorEntry, PreloadArguments, PreloadMode, ProgramEntry

linux_only = pytest.mark.skipif(sys.platform != 'linux', reason='the preload process reads /proc and needs a subreaper')

WAIT_SECONDS: Final = 60.0
CHILDREN: Final = 2
PR_SET_CHILD_SUBREAPER: Final = 36
_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]

# The worker sends its init frame first. The core alone writes that frame, so the program takes it as read here.
_PROGRAM: Final = """
import sys
from perennial.core.worker import preload_main
preload_main._read_init_frame = lambda sock: preload_main.InitRead()
preload_main.main(sys.argv[1:])
"""

# `time.sleep` as Python has it where libfaketime shifts the wall clock: the kernel refuses its end time.
_PROGRAM_WHOSE_SLEEP_IS_REFUSED: Final = (
    """
import errno, os, time
def refused(seconds):
    raise OSError(errno.EINVAL, os.strerror(errno.EINVAL))
time.sleep = refused
"""
    + _PROGRAM
)

# A first step of the forked child that fails, before the child runs its program.
_PROGRAM_WHOSE_CHILD_CANNOT_START: Final = """
from perennial.core.worker import preload_main
def fails(worker_pid):
    raise OSError('the first step of the child failed')
preload_main._bind_to_worker = fails
""" + _PROGRAM

_CHILD_SCRIPT: Final = """
import ctypes, gc, json, os, pathlib, signal, sys

death_signal = ctypes.c_int()
unused = ctypes.c_ulong(0)
ctypes.CDLL(None).prctl(ctypes.c_int(2), ctypes.byref(death_signal), unused, unused, unused)
sockets = []
for name in os.listdir('/proc/self/fd'):
    try:
        if os.readlink('/proc/self/fd/' + name).startswith('socket:'):
            sockets.append(int(name))
    except OSError:
        pass
facts = {{
    'pid': os.getpid(), 'parent': os.getppid(), 'session': os.getsid(0), 'frozen': gc.get_freeze_count(),
    'death_signal': death_signal.value, 'ignores_sigint': signal.getsignal(signal.SIGINT) == signal.SIG_IGN,
    'sockets': [fd for fd in sockets if fd > 2], 'argv': sys.argv, 'locator': os.environ.get({variable!r}),
    'threads': len(os.listdir('/proc/self/task')), 'core': sys.modules['perennial._core'].core_state(),
}}
folder = pathlib.Path(sys.argv[1])
part = folder / (str(os.getpid()) + '.part')
part.write_text(json.dumps(facts))
part.rename(folder / (str(os.getpid()) + '.json'))
"""


@pytest.mark.parametrize(
    ('words', 'expected'),
    [
        (['locator', 'm:app', '7', '12', 'library'], PreloadArguments(LocatorEntry('m:app'), 7, 12, PreloadMode.LIBRARY)),
        (['locator', 'm:app', '7', '12', 'app'], PreloadArguments(LocatorEntry('m:app'), 7, 12, PreloadMode.APP)),
        (
            ['script', '/a.py', '--x', '1', '7', '12', 'library'],
            PreloadArguments(ProgramEntry(('script', '/a.py', '--x', '1')), 7, 12, PreloadMode.LIBRARY),
        ),
        (['module', 'pkg.main', '7', '12', 'library'], PreloadArguments(ProgramEntry(('module', 'pkg.main')), 7, 12, PreloadMode.LIBRARY)),
    ],
    ids=['locator', 'app-mode', 'script-with-arguments', 'module'],
)
def test_the_command_line_names_the_entry_the_socket_the_worker_and_the_mode(words: list[str], expected: PreloadArguments) -> None:
    assert preload_main.parse_preload_arguments(words) == expected


def test_linux_keeps_the_whole_name_of_the_preload_process() -> None:
    """`ps -o comm`, `pgrep` and `psutil` show at most 15 bytes. A longer name is found by nobody."""
    assert len(preload_main.PRELOAD_PROCESS_NAME.encode()) <= 15


@pytest.mark.parametrize(
    'words',
    [
        ['locator', 'm:app', '7', '12'],
        ['locator', '', '7', '12', 'library'],
        ['locator', 'm:app', 'extra', '7', '12', 'library'],
        ['other', 'm:app', '7', '12', 'library'],
        ['script', '7', '12', 'library', 'library'],
        ['locator', 'm:app', '-1', '12', 'library'],
        ['locator', 'm:app', '7', '0', 'library'],
        ['locator', 'm:app', '7', '12', 'none'],
    ],
)
def test_a_command_line_that_the_core_does_not_write_is_refused(words: list[str]) -> None:
    assert isinstance(preload_main.parse_preload_arguments(words), BadArguments)


@contextlib.contextmanager
def _preload_process(
    words: list[str], mode: str, *, program: str = _PROGRAM, stderr: IO[bytes] | None = None
) -> Generator[tuple[subprocess.Popen[bytes], socket.socket]]:
    """The running `program` with `words` as its entry, and the worker's end of its socket. Its end is waited for."""
    worker_end, preload_end = socket.socketpair()
    with worker_end:
        worker_end.settimeout(WAIT_SECONDS)
        with preload_end:
            process = subprocess.Popen(
                [sys.executable, '-c', program, *words, str(preload_end.fileno()), str(os.getpid()), mode],
                pass_fds=(preload_end.fileno(),),
                stdin=subprocess.DEVNULL,
                stderr=stderr,
                env={**os.environ, APP_LOCATOR_VARIABLE: 'a.locator:of_the_environment'},
                cwd=_PY_ROOT,
            )
        try:
            yield process, worker_end
        finally:
            worker_end.close()
            try:
                process.wait(timeout=WAIT_SECONDS)
            finally:
                process.kill()


def _refusal(tmp_path: pathlib.Path, body: str) -> tuple[bytes, int]:
    """The answer of the program in the mode `app` to an app module with `body`, and its exit code."""
    module = f'guarded_{tmp_path.name.replace("-", "_")}'
    (tmp_path / f'{module}.py').write_text(textwrap.dedent(body) + '\napp = None\n', encoding='utf-8')
    environment_path = os.pathsep.join([str(tmp_path), str(_PY_ROOT)])
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv('PYTHONPATH', environment_path)
        with _preload_process(['locator', f'{module}:app'], 'app') as (process, worker_end):
            answer = worker_end.recv(65536)
            if answer == _core.encode_preload_ready(process.pid):
                return answer, 0
            return answer, process.wait(timeout=WAIT_SECONDS)


@linux_only
def test_an_app_that_leaves_nothing_behind_can_be_shared(tmp_path: pathlib.Path) -> None:
    _answer, exit_code = _refusal(tmp_path, '')
    assert exit_code == 0


@linux_only
@pytest.mark.parametrize(
    ('body', 'reason'),
    [
        (
            'import threading, time\nthreading.Thread(target=time.sleep, args=(60,), daemon=True, name="left").start()',
            "threads started during the import: ['left']",
        ),
        ('raise RuntimeError("bad app")', 'app import failed: RuntimeError: bad app'),
        ('raise SystemExit(3)', 'app import failed: SystemExit: 3'),
    ],
    ids=['thread', 'exception', 'exit'],
)
def test_an_app_that_a_fork_would_copy_wrong_is_refused_with_the_cause(tmp_path: pathlib.Path, body: str, reason: str) -> None:
    assert _refusal(tmp_path, body) == (_core.encode_preload_refused(reason), _core.protocol_numbers().boot_failed_exit_code)


@linux_only
def test_an_app_that_opens_a_socket_is_refused(tmp_path: pathlib.Path) -> None:
    answer, exit_code = _refusal(tmp_path, 'import socket\nkept = socket.socket()')
    assert b'the import opened sockets' in answer and exit_code == _core.protocol_numbers().boot_failed_exit_code


@linux_only
def test_the_app_of_a_program_of_the_user_is_not_imported_before_a_fork(tmp_path: pathlib.Path) -> None:
    with _preload_process(['script', str(tmp_path / 'never_run.py')], 'app') as (process, worker_end):
        assert b'cannot be imported before a fork' in worker_end.recv(65536)
        assert process.wait(timeout=WAIT_SECONDS) == _core.protocol_numbers().boot_failed_exit_code


@dataclass(frozen=True)
class ChildFacts:
    """What the script of a child wrote about its process. The names are the keys of its JSON."""

    pid: int
    parent: int
    session: int
    frozen: int
    death_signal: int
    ignores_sigint: bool
    sockets: list[int]
    argv: list[str]
    locator: str | None
    threads: int
    core: str


@dataclass(frozen=True)
class ForkedChildren:
    """What `CHILDREN` children of one preload process saw, by their pid."""

    facts: dict[int, ChildFacts]
    argv: list[str]


def _set_subreaper(enabled: bool) -> None:
    unused = ctypes.c_ulong(0)
    flag = ctypes.c_ulong(int(enabled))
    assert ctypes.CDLL(None).prctl(ctypes.c_int(PR_SET_CHILD_SUBREAPER), flag, unused, unused, unused) == 0


def _fork_one(worker_end: socket.socket) -> bytes:
    """Asks for one child as the core does, and gives the answer."""
    given, kept = socket.socketpair()
    with given, kept:
        socket.send_fds(worker_end, [bytes([_core.protocol_numbers().spawn_request_byte])], [given.fileno()])
        return worker_end.recv(65536)


@pytest.fixture(scope='module')
def forked(tmp_path_factory: pytest.TempPathFactory) -> ForkedChildren:
    folder = tmp_path_factory.mktemp('forked')
    script = folder / 'child.py'
    script.write_text(_CHILD_SCRIPT.format(variable=APP_LOCATOR_VARIABLE), encoding='utf-8')
    answers: list[bytes] = []
    _set_subreaper(True)
    try:
        with _preload_process(['script', str(script), str(folder)], 'library') as (process, worker_end):
            assert worker_end.recv(65536) == _core.encode_preload_ready(process.pid)
            answers.extend(_fork_one(worker_end) for _ in range(CHILDREN))
            deadline = time.monotonic() + WAIT_SECONDS
            while len(list(folder.glob('*.json'))) < CHILDREN:
                assert time.monotonic() < deadline, 'the children did not run'
                time.sleep(0.02)
        assert process.returncode == 0, 'the preload process ends in order when its worker closes the socket'
    finally:
        _set_subreaper(False)
    facts = {int(file.stem): ChildFacts(**json.loads(file.read_text(encoding='utf-8'))) for file in folder.glob('*.json')}
    for pid in facts:
        # The program ends before `app.serve()`, which is a failed boot. The status is here: this process is the parent.
        assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == _core.protocol_numbers().boot_failed_exit_code
    assert sorted(answers) == sorted(_core.encode_child_forked(pid) for pid in facts)
    return ForkedChildren(facts, [str(script), str(folder)])


@linux_only
def test_each_child_belongs_to_the_worker_leads_its_session_and_dies_with_the_worker(forked: ForkedChildren) -> None:
    assert len(forked.facts) == CHILDREN
    for pid, facts in forked.facts.items():
        assert (facts.pid, facts.parent, facts.session) == (pid, os.getpid(), pid)
        assert facts.death_signal == signal.SIGKILL and facts.ignores_sigint


@linux_only
def test_each_child_shares_the_frozen_heap_and_starts_with_one_thread_and_no_core(forked: ForkedChildren) -> None:
    for facts in forked.facts.values():
        assert facts.frozen > 0
        assert (facts.threads, facts.core) == (1, 'not_started')


@linux_only
def test_each_child_holds_its_own_socket_alone_and_runs_the_program_with_its_own_arguments(forked: ForkedChildren) -> None:
    for facts in forked.facts.values():
        assert len(facts.sockets) == 1, facts.sockets
        assert facts.argv == forked.argv
        assert facts.locator is None


def _exit_code_and_errors_of_a_child(folder: pathlib.Path, program: str) -> tuple[int, str]:
    """Forks one child of `program` that runs the child script, and gives its exit code and the standard error."""
    script = folder / 'child.py'
    script.write_text(_CHILD_SCRIPT.format(variable=APP_LOCATOR_VARIABLE), encoding='utf-8')
    errors = folder / 'errors.txt'
    _set_subreaper(True)
    try:
        with (
            errors.open('wb') as stderr,
            _preload_process(['script', str(script), str(folder)], 'library', program=program, stderr=stderr) as (
                process,
                worker_end,
            ),
        ):
            assert worker_end.recv(65536) == _core.encode_preload_ready(process.pid)
            _fork_one(worker_end)
        assert process.returncode == 0
        # The preload process is reaped above, so the one child that is left is the forked one.
        _, status = os.waitpid(-1, 0)
    finally:
        _set_subreaper(False)
    return os.waitstatus_to_exitcode(status), errors.read_text(encoding='utf-8')


@linux_only
def test_a_child_reaches_its_program_where_time_sleep_is_refused(tmp_path: pathlib.Path) -> None:
    exit_code, errors = _exit_code_and_errors_of_a_child(tmp_path, _PROGRAM_WHOSE_SLEEP_IS_REFUSED)
    assert len(list(tmp_path.glob('*.json'))) == 1, errors
    # The program ends before `app.serve()`, which is a failed boot.
    assert exit_code == _core.protocol_numbers().boot_failed_exit_code, errors


@linux_only
def test_a_child_that_fails_before_its_program_is_a_failed_boot_and_names_the_cause(tmp_path: pathlib.Path) -> None:
    exit_code, errors = _exit_code_and_errors_of_a_child(tmp_path, _PROGRAM_WHOSE_CHILD_CANNOT_START)
    assert exit_code == _core.protocol_numbers().boot_failed_exit_code
    assert 'OSError: the first step of the child failed' in errors
    assert not list(tmp_path.glob('*.json'))
