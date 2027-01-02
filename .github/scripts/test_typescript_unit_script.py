"""clients/typescript/ci/unit.sh with stand-ins for `bun` and `node`: both runs take every test file, also those in subfolders, and a
file that passes no test on Bun ends the script."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Final

ROOT: Final = Path(__file__).resolve().parents[2]
CLIENT: Final = ROOT / 'clients' / 'typescript'
NODE_FOLDERS: Final = ('tests/unit', 'tests/typing', 'tests/packages')
PRELOADED: Final = ['--import', './tests/support/dev_addon_preload.ts', '--test']
# Writes the report that `bun test` writes: each test file passed one test, but the file EMPTY is not there.
BUN: Final = """#!/usr/bin/env bash
[ "$1" = test ] || exit 0
for argument in "$@"; do case "$argument" in --reporter-outfile=*) report="${argument#*=}" ;; esac; done
{
  echo '<testsuites>'
  find tests -name '*.test.ts' | while read -r file; do
    [ "$file" = "${EMPTY:-}" ] || echo "<testsuite file=\\"$file\\" tests=\\"1\\" skipped=\\"0\\" failures=\\"0\\"/>"
  done
  echo '</testsuites>'
} >"$report"
"""
# `node -e` lists the projects of the workspace: one is enough here.
NODE: Final = """#!/usr/bin/env bash
if [ "$1" = -e ]; then echo "$PROJECT"; exit 0; fi
printf '%s\\t' "$@" >>"$CALLS"; echo >>"$CALLS"
"""


def unit_script(folder: Path, empty: str) -> tuple[subprocess.CompletedProcess[str], list[list[str]]]:
    for name, text in (('bun', BUN), ('node', NODE)):
        (folder / name).write_text(text)
        (folder / name).chmod(0o755)
    calls = folder / 'calls'
    calls.write_text('')
    environment = os.environ | {'PATH': f'{folder}:{os.environ["PATH"]}', 'CALLS': str(calls), 'PROJECT': str(CLIENT / 'perennial'), 'EMPTY': empty}
    ended = subprocess.run([str(CLIENT / 'ci' / 'unit.sh')], env=environment, capture_output=True, text=True, check=False, timeout=60)
    return ended, [line.rstrip('\t').split('\t') for line in calls.read_text().splitlines()]


def test_the_node_run_takes_the_test_files_of_subfolders_too(tmp_path: Path) -> None:
    ended, node_calls = unit_script(tmp_path, empty='')
    assert ended.returncode == 0, ended.stderr
    (files,) = [call[len(PRELOADED) :] for call in node_calls if call[: len(PRELOADED)] == PRELOADED]
    assert files == sorted(path.relative_to(CLIENT).as_posix() for folder in NODE_FOLDERS for path in (CLIENT / folder).rglob('*.test.ts'))
    assert any(file.startswith('tests/unit/tools/') for file in files)


def test_a_file_that_passes_no_test_on_bun_ends_the_script(tmp_path: Path) -> None:
    empty = 'tests/unit/tools/bin.test.ts'
    ended, node_calls = unit_script(tmp_path, empty)
    assert ended.returncode == 1
    assert ended.stderr == f'error: {empty} passed no test\n'
    assert [call for call in node_calls if call[:1] != ['--version']] == []
