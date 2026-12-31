"""clients/typescript/ci/unit.sh: the Node run finds every unit, typing, and package test file recursively."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Final

ROOT: Final[Path] = Path(__file__).resolve().parents[2]
TS_ROOT: Final[Path] = ROOT / 'clients' / 'typescript'
UNIT_SCRIPT: Final[Path] = TS_ROOT / 'ci' / 'unit.sh'
NODE_TEST_DIRS: Final[tuple[str, ...]] = ('tests/unit', 'tests/typing', 'tests/packages')
PRELOAD_PREFIX: Final[tuple[str, ...]] = ('--import', './tests/support/dev_addon_preload.ts', '--test')


def run_unit_script(folder: Path) -> tuple[int, list[list[str]], str]:
    """Run unit.sh with stand-ins for bun and node; return exit code, recorded node argv lists, and stderr."""
    calls = folder / 'node-calls'
    calls.write_text('', encoding='utf-8')
    bun = folder / 'bun'
    bun.write_text('#!/usr/bin/env bash\nexit 0\n', encoding='utf-8')
    bun.chmod(0o755)
    node = folder / 'node'
    node.write_text(
        '#!/usr/bin/env bash\n'
        'if [[ "${1:-}" == "-e" ]]; then\n'
        '  printf \'%s\\n\' "$FAKE_PROJECT"\n'
        '  exit 0\n'
        'fi\n'
        '{\n'
        '  for arg in "$@"; do\n'
        '    printf \'%s\\t\' "$arg"\n'
        '  done\n'
        '  printf \'\\n\'\n'
        '} >>"$CALLS"\n',
        encoding='utf-8',
    )
    node.chmod(0o755)
    environment = os.environ | {
        'PATH': f'{folder}:{os.environ["PATH"]}',
        'CALLS': str(calls),
        'FAKE_PROJECT': str(TS_ROOT / 'perennial'),
    }
    ended = subprocess.run(
        [str(UNIT_SCRIPT)],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    node_calls = [line.rstrip('\t').split('\t') for line in calls.read_text(encoding='utf-8').splitlines()]
    return ended.returncode, node_calls, ended.stderr


def test_the_node_run_includes_every_test_file_recursively(tmp_path: Path) -> None:
    code, node_calls, stderr = run_unit_script(tmp_path)
    assert code == 0, stderr
    preload_runs = [argv[len(PRELOAD_PREFIX) :] for argv in node_calls if tuple(argv[: len(PRELOAD_PREFIX)]) == PRELOAD_PREFIX]
    assert len(preload_runs) == 1, node_calls
    expected = sorted(
        path.relative_to(TS_ROOT).as_posix()
        for folder in NODE_TEST_DIRS
        for path in (TS_ROOT / folder).rglob('*.test.ts')
        if path.is_file()
    )
    nested_tool_tests = [path for path in expected if path.startswith('tests/unit/tools/')]
    assert nested_tool_tests, 'expected nested tests under tests/unit/tools/'
    assert preload_runs[0] == expected
