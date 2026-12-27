"""scripts/run_e2e_suite.sh: its parts run each file once, with a stand-in for uv."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def run(folder: Path, *arguments: str) -> tuple[int, list[str]]:
    """The exit code, and the arguments of each pytest call."""
    uv = folder / 'uv'
    uv.write_text('#!/usr/bin/env bash\necho "$*" >>"$CALLS"\n', encoding='utf-8')
    uv.chmod(0o755)
    calls = folder / 'calls'
    calls.write_text('', encoding='utf-8')
    environment = os.environ | {'PATH': f'{folder}:{os.environ["PATH"]}', 'CALLS': str(calls)}
    command = [str(ROOT / 'scripts/run_e2e_suite.sh'), *arguments]
    ended = subprocess.run(command, cwd=ROOT, env=environment, capture_output=True, check=False, timeout=30)
    return ended.returncode, calls.read_text(encoding='utf-8').splitlines()


def test_the_parts_run_each_file_once_with_the_other_arguments(tmp_path: Path) -> None:
    code, whole = run(tmp_path, '-v')
    files = sorted(file.name for file in (ROOT / 'clients/python/tests/e2e').glob('test_*.py'))
    assert code == 0 and [call.split('/')[-1] for call in whole] == [f'{file} -v' for file in files]
    first, second = run(tmp_path, '--part', '1/2', '-v'), run(tmp_path, '--part', '2/2', '-v')
    assert (first[0], second[0]) == (0, 0)
    assert first[1] and second[1] and sorted(first[1] + second[1]) == sorted(whole)


@pytest.mark.parametrize(('part', 'code'), [('0/2', 2), ('3/2', 2), ('two', 2), ('', 2), ('9999/9999', 1)])
def test_a_part_that_is_none_or_holds_no_file_is_refused(tmp_path: Path, part: str, code: int) -> None:
    assert run(tmp_path, '--part', part) == (code, [])
