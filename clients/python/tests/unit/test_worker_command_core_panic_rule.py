"""What a panic in a background thread of the core does to the process of `perennial worker`: the process ends, and its
supervisor starts it again. A program that used the core before it runs the command keeps its own rule."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

import pytest

_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_COMMAND = "cli.main(['worker', 'no_such_module_of_a_worker:app'])"


@pytest.mark.parametrize(
    ('program', 'rule'),
    [
        pytest.param(_COMMAND, 'ABORT_PROCESS', id='the_worker_command'),
        pytest.param(f"core.set_panic_rule('STOP_CORE'); {_COMMAND}", 'STOP_CORE', id='a_program_with_its_own_rule'),
        pytest.param("cli.main(['check', 'no_such_module_of_a_worker:app'])", 'STOP_CORE', id='another_command'),
    ],
)
def test_the_worker_command_ends_its_process_at_a_core_panic(program: str, rule: str) -> None:
    script = f'import perennial._core as core\nfrom perennial.core import cli\n{program}\nprint(core.panic_rule())'
    environment = {**os.environ, 'PYTHONPATH': str(_PY_ROOT)}
    ran = subprocess.run([sys.executable, '-c', script], env=environment, capture_output=True, text=True, timeout=60, check=False)
    assert ran.stdout.splitlines()[-1:] == [rule], (ran.stdout, ran.stderr)
