"""`SIGTERM` ends the `perennial` command also before `serve`, with an exit status and not by the default action of the
signal: the kernel drops a signal with no handler for the first process of a container."""

from __future__ import annotations

import os
import pathlib
import signal
import subprocess
import sys

import pytest

_PYTHON_ROOT = pathlib.Path(__file__).parents[2]

_MODULE = """
import time

print('the import runs', flush=True)
time.sleep(60)
"""


@pytest.mark.parametrize('command', ['worker', 'check'])
def test_a_sigterm_while_the_module_is_imported_ends_the_command_with_143(tmp_path: pathlib.Path, command: str) -> None:
    (tmp_path / 'slow_app.py').write_text(_MODULE, encoding='utf-8')
    with subprocess.Popen(
        [sys.executable, '-m', 'perennial.core.cli', command, 'slow_app:app'],
        cwd=tmp_path,
        env=os.environ | {'PYTHONPATH': str(_PYTHON_ROOT)},
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout is not None
            assert process.stdout.readline() == 'the import runs\n'
            process.send_signal(signal.SIGTERM)
            # A process that the signal itself ends has the status -15 here.
            assert process.wait(timeout=20) == 143
        finally:
            process.kill()
