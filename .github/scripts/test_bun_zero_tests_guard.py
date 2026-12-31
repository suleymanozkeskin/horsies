"""Bun exits 0 when a test file registers no test; CI guards fail when no test passes."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any, Final

import yaml

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
TS_ROOT: Final[Path] = REPOSITORY / 'clients' / 'typescript'
UNIT_SCRIPT: Final[Path] = TS_ROOT / 'ci' / 'unit.sh'
TESTS_FULL_WORKFLOW: Final[Path] = REPOSITORY / '.github' / 'workflows' / 'tests-full.yml'
UNIT_TEST_DIRS: Final[tuple[str, ...]] = (
    'tests/unit',
    'tests/typing',
    'tests/lint',
    'tests/packages',
    'tests/docs-check',
)
WITH_BASH: Final[tuple[str, ...]] = ('bash', '--noprofile', '--norc', '-eo', 'pipefail')


def unit_test_files() -> list[str]:
    """The sorted list of TypeScript test files that ci/unit.sh runs with Bun."""
    found: list[str] = []
    for folder in UNIT_TEST_DIRS:
        for path in (TS_ROOT / folder).rglob('*.test.ts'):
            if path.is_file():
                found.append(f'./{path.relative_to(TS_ROOT).as_posix()}')
    return sorted(found)


def run_unit_script(
    folder: Path,
    *,
    zero_pass_file: str | None = None,
    fail_file: str | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    """Runs ci/unit.sh with stub bun and node binaries on PATH."""
    bun = folder / 'bun'
    bun.write_text(
        '#!/usr/bin/env bash\n'
        'set -euo pipefail\n'
        'case "${1:-}" in\n'
        '  --revision)\n'
        '    echo "1.4.0"\n'
        '    ;;\n'
        '  test)\n'
        '    [ "${2:-}" = "--tsconfig-override" ] && [ "${3:-}" = "./tests/tsconfig.json" ] && [ -n "${4:-}" ]\n'
        '    test_file="$4"\n'
        '    printf "%s\\n" "$test_file" >>"$CALLS"\n'
        '    if [ -n "${FAIL_FILE:-}" ] && [ "$test_file" = "$FAIL_FILE" ]; then\n'
        '      echo "boom" >&2\n'
        '      exit 7\n'
        '    fi\n'
        '    if [ -n "${ZERO_PASS_FILE:-}" ] && [ "$test_file" = "$ZERO_PASS_FILE" ]; then\n'
        '      echo " 0 pass" >&2\n'
        '    else\n'
        '      echo " 1 pass" >&2\n'
        '    fi\n'
        '    ;;\n'
        '  *)\n'
        '    exit 0\n'
        '    ;;\n'
        'esac\n',
        encoding='utf-8',
    )
    bun.chmod(0o755)

    node = folder / 'node'
    node.write_text(
        '#!/usr/bin/env bash\n'
        'set -euo pipefail\n'
        'case "${1:-}" in\n'
        '  --version)\n'
        '    echo "v26.0.0"\n'
        '    ;;\n'
        '  -e)\n'
        '    echo "perennial"\n'
        '    ;;\n'
        '  *)\n'
        '    exit 0\n'
        '    ;;\n'
        'esac\n',
        encoding='utf-8',
    )
    node.chmod(0o755)

    calls = folder / 'calls'
    calls.write_text('', encoding='utf-8')
    environment = os.environ | {
        'PATH': f'{folder}:{os.environ["PATH"]}',
        'CALLS': str(calls),
    }
    if zero_pass_file is not None:
        environment['ZERO_PASS_FILE'] = zero_pass_file
    if fail_file is not None:
        environment['FAIL_FILE'] = fail_file

    ended = subprocess.run(
        [str(UNIT_SCRIPT)],
        cwd=REPOSITORY,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    return ended, calls.read_text(encoding='utf-8').splitlines()


def generated_e2e_step_script() -> str:
    """The script of the `Run the TypeScript cases` step in tests-full.yml."""
    document: dict[Any, Any] = yaml.safe_load(TESTS_FULL_WORKFLOW.read_text(encoding='utf-8'))
    steps: list[dict[str, Any]] = document['jobs']['typescript-generated']['steps']
    matches = [step for step in steps if step.get('name') == 'Run the TypeScript cases']
    assert len(matches) == 1, matches
    step = matches[0]
    assert step.get('shell') == 'bash'
    script: str = step['run']
    return script


def run_generated_e2e_step(folder: Path, summary_line: str) -> subprocess.CompletedProcess[str]:
    """Runs the `Run the TypeScript cases` workflow step with a stub bun binary."""
    bun = folder / 'bun'
    bun.write_text(f'#!/usr/bin/env bash\necho "{summary_line}" >&2\n', encoding='utf-8')
    bun.chmod(0o755)
    script = folder / 'step.sh'
    script.write_text(generated_e2e_step_script(), encoding='utf-8')
    environment = os.environ | {'PATH': f'{folder}:{os.environ["PATH"]}'}
    return subprocess.run(
        [*WITH_BASH, str(script)],
        cwd=TS_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def test_unit_sh_fails_when_a_bun_test_file_passes_no_test(tmp_path: Path) -> None:
    files = unit_test_files()
    assert len(files) >= 2
    ended, calls = run_unit_script(tmp_path, zero_pass_file=files[1])
    assert ended.returncode == 1
    assert 'passed no test' in ended.stderr
    assert files[1] in ended.stderr
    assert calls == files[:2]


def test_unit_sh_passes_when_every_bun_test_file_passes_a_test(tmp_path: Path) -> None:
    files = unit_test_files()
    assert files
    ended, calls = run_unit_script(tmp_path)
    assert ended.returncode == 0
    assert calls == files


def test_unit_sh_preserves_nonzero_exit_status_from_bun_test(tmp_path: Path) -> None:
    files = unit_test_files()
    assert files
    ended, calls = run_unit_script(tmp_path, fail_file=files[0])
    assert ended.returncode == 7
    assert 'boom' in ended.stdout
    assert calls == [files[0]]


def test_generated_e2e_step_fails_when_bun_passes_no_test(tmp_path: Path) -> None:
    ended = run_generated_e2e_step(tmp_path, ' 0 pass')
    assert ended.returncode == 1
    assert 'passed no test' in ended.stderr


def test_generated_e2e_step_passes_when_bun_passes_a_test(tmp_path: Path) -> None:
    ended = run_generated_e2e_step(tmp_path, ' 1 pass')
    assert ended.returncode == 0
