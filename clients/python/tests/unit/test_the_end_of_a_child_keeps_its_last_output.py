"""The end of a worker child: the output of its bodies and its `atexit` handlers are not lost. Each case runs in a process
of its own, because the end of a child ends the process."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_HEAD = 'import atexit, sys, threading, time\nfrom perennial.core.worker.child_main import end_child\n'


def _ended(program: str) -> tuple[int, list[str], str]:
    """`(exit code, lines of stdout, text of stderr)` of `program`, whose streams are pipes, so stdout is buffered."""
    env = dict(os.environ, PYTHONPATH=str(PY_ROOT), PYTHONDONTWRITEBYTECODE='1')
    env.pop('PYTHONUNBUFFERED', None)
    done = subprocess.run([sys.executable, '-c', _HEAD + program], env=env, capture_output=True, text=True, timeout=60, check=False)
    return done.returncode, done.stdout.splitlines(), done.stderr


def test_a_child_that_stopped_in_order_runs_its_atexit_handlers_and_flushes_its_output() -> None:
    code, lines, stderr = _ended("atexit.register(print, 'handler')\nprint('body')\nend_child(0)\n")
    assert (code, lines, stderr) == (0, ['body', 'handler'], '')


def test_a_child_that_failed_keeps_its_exit_code_and_its_output_and_runs_no_handler() -> None:
    code, lines, _ = _ended("atexit.register(print, 'handler')\nprint('body')\nend_child(173)\n")
    assert (code, lines) == (173, ['body'])


def test_a_handler_that_raises_does_not_change_the_end_of_the_child() -> None:
    code, lines, stderr = _ended(
        "def fails():\n    raise RuntimeError('no collector')\natexit.register(fails)\nprint('body')\nend_child(0)\n"
    )
    assert (code, lines) == (0, ['body'])
    assert 'no collector' in stderr


def test_a_thread_that_still_runs_does_not_hold_the_child() -> None:
    code, lines, _ = _ended("threading.Thread(target=time.sleep, args=(50,)).start()\nprint('body')\nend_child(0)\n")
    assert (code, lines) == (0, ['body'])


def test_a_closed_stream_does_not_change_the_end_of_the_child() -> None:
    code, _, stderr = _ended('sys.stdout.close()\nend_child(0)\n')
    assert (code, stderr) == (0, '')
