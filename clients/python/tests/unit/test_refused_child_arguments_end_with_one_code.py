"""Each program of a child process ends with the code `BAD_ARGUMENTS` of the core when it cannot use its arguments."""

from __future__ import annotations

import subprocess
import sys
from typing import Final

import pytest

_BAD_ARGUMENTS: Final = 73


@pytest.mark.parametrize('arguments', [[], ['3', 'no-pid']], ids=['none', 'no_pid'])
@pytest.mark.parametrize('program', ['child_main', 'child_launch', 'preload_main'])
def test_a_child_program_that_cannot_use_its_arguments_ends_with_the_code_of_the_core(program: str, arguments: list[str]) -> None:
    command = [sys.executable, '-m', f'perennial.core.worker.{program}', *arguments]
    ended = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    assert ended.returncode == _BAD_ARGUMENTS, ended.stderr
    assert 'bad arguments: ' in ended.stderr
