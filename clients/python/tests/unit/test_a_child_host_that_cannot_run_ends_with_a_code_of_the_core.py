"""A child whose core host gets no thread, and a child that meets a defect beside its running host, end with a code of the
core. The worker gets the cause of a failed boot on the socket of the child."""

from __future__ import annotations

import os
import pathlib
import socket
import subprocess
import sys
from typing import Final

import pytest

import perennial._core as _core

_PY_ROOT: Final = pathlib.Path(__file__).resolve().parents[2]
_WAIT_SECONDS: Final = 60
_BOOT_FAILED: Final = 75
_DEFECT_BEFORE_ANY_BODY: Final = 86

_APP: Final = """
import perennial

created = perennial.Perennial.create(perennial.Definitions(), database=perennial.Database(url='postgresql://nobody@127.0.0.1:1/none'))
assert isinstance(created, perennial.Ok), created
app = created.value
"""

_NO_THREAD_FOR_THE_HOST: Final = """
import threading

start_of_a_thread = threading.Thread.start


def start(thread):
    if thread.name == 'perennial-child-host':
        raise RuntimeError("can't start new thread")
    start_of_a_thread(thread)


threading.Thread.start = start
"""

_A_DEFECT_BESIDE_THE_HOST: Final = """
from perennial.core.worker import child_main


def run_loop_until(host_ended, loop):
    raise RuntimeError('planned beside the host')


child_main.run_loop_until = run_loop_until
"""


def _ended_child(folder: pathlib.Path, module: str, before: str) -> tuple[subprocess.CompletedProcess[str], bytes]:
    """Runs the child program `module` after the code `before`, on a socket of this process. Gives its end and the bytes
    that it wrote to the worker."""
    (folder / 'app_of_the_child.py').write_text(_APP, encoding='utf-8')
    (folder / 'program.py').write_text('from app_of_the_child import app\n\napp.serve()\n', encoding='utf-8')
    program = {'child_main': ['--app', 'app_of_the_child:app'], 'child_launch': ['script', str(folder / 'program.py')]}[module]
    code = f'{before}\nimport sys\nfrom perennial.core.worker import {module}\n\n{module}.main(sys.argv[1:])\n'
    worker_end, child_end = socket.socketpair()
    with worker_end, child_end:
        ended = subprocess.run(
            [sys.executable, '-c', code, *program, str(child_end.fileno()), str(os.getpid())],
            cwd=folder,
            env={**os.environ, 'PYTHONPATH': os.pathsep.join([str(_PY_ROOT), str(folder)])},
            pass_fds=[child_end.fileno()],
            capture_output=True,
            text=True,
            timeout=_WAIT_SECONDS,
            check=False,
        )
        # The child ended, so this is the last open end: a read gives what the child wrote, or the end of the socket.
        child_end.close()
        written = worker_end.recv(65536)
    return ended, written


@pytest.mark.parametrize('module', ['child_main', 'child_launch'])
def test_a_child_with_no_thread_for_its_host_is_a_failed_boot_and_the_worker_gets_the_cause(
    tmp_path: pathlib.Path, module: str
) -> None:
    ended, written = _ended_child(tmp_path, module, _NO_THREAD_FOR_THE_HOST)
    cause = _core.encode_boot_failed_frame('THREAD_START_REFUSED', None, 'RuntimeError', "can't start new thread")
    assert (ended.returncode, written) == (_BOOT_FAILED, cause), ended.stderr


@pytest.mark.parametrize('module', ['child_main', 'child_launch'])
def test_a_defect_beside_the_running_host_ends_the_child_with_the_code_of_a_defect(tmp_path: pathlib.Path, module: str) -> None:
    ended, _written = _ended_child(tmp_path, module, _A_DEFECT_BESIDE_THE_HOST)
    assert ended.returncode == _DEFECT_BEFORE_ANY_BODY, ended.stderr
    assert 'a defect beside the core host: RuntimeError: planned beside the host' in ended.stderr
