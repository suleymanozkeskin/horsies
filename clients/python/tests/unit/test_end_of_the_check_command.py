"""`perennial check` ends with its answer, also when the module of the app left a thread running."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]

_MODULE = """
import atexit, threading, time
import perennial

def _work():
    time.sleep({seconds})

atexit.register(lambda: print('the exit handler ran', flush=True))
threading.Thread(target=_work, daemon=False).start()
definitions = perennial.Definitions()
"""


def _check(folder: pathlib.Path, *, seconds: float) -> subprocess.CompletedProcess[str]:
    """Runs the command on a module whose thread works for `seconds`. A process that does not end fails the test."""
    (folder / 'left_a_thread.py').write_text(_MODULE.format(seconds=seconds), encoding='utf-8')
    return subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', 'check', 'left_a_thread:definitions'],
        cwd=folder,
        env={**os.environ, 'PYTHONPATH': str(_PY_ROOT)},
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def test_a_thread_that_never_ends_does_not_hold_the_check(tmp_path: pathlib.Path) -> None:
    ended = _check(tmp_path, seconds=600)
    assert ended.returncode == 0, ended
    assert 'the exit handler ran' in ended.stdout, ended


def test_a_thread_that_ends_soon_changes_nothing(tmp_path: pathlib.Path) -> None:
    ended = _check(tmp_path, seconds=0.05)
    assert ended.returncode == 0, ended
    assert ended.stdout.count('the exit handler ran') == 1, ended
