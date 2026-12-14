"""Typing tests: strict pyright on `horsies/` and all v9 test/program files (including 52 NEG cases)."""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]
_V9_ROOT = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v9'
)


def test_v9_strict_pyright_and_negative_cases(tmp_path: pathlib.Path) -> None:
    """Strict pyright passes with 0 errors on `horsies` and all 55 v9 test/program files (52 NEG lines)."""
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    assert pyright_bin.exists(), f'pyright not found at {pyright_bin}'

    # 1. Real package strict check.
    pkg_res = subprocess.run(
        [str(pyright_bin), '-p', 'pyproject.toml', 'horsies'],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert pkg_res.returncode == 0, f'package pyright failed:\n{pkg_res.stdout}\n{pkg_res.stderr}'

    # 2. All v9 test files (including negative_cases.py with reportUnnecessaryTypeIgnoreComment=true)
    #    plus all 6 v9 programs against our real clients/python/horsies package.
    neg_file = _V9_ROOT / 'tests' / 'python' / 'negative_cases.py'
    neg_count = sum(1 for line in neg_file.read_text(encoding='utf-8').splitlines() if '# NEG:' in line)
    assert neg_count >= 52, f'expected at least 52 NEG lines, found {neg_count}'

    cfg_path = tmp_path / 'v9-pyright.json'
    rel = lambda target: str(pathlib.Path(target).relative_to(tmp_path, walk_up=True))
    cfg_path.write_text(
        json.dumps(
            {
                'include': [
                    rel(_V9_ROOT / 'tests' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'acme-billing' / 'python'),
                ],
                'extraPaths': [
                    rel(_PY_CLIENT_DIR),
                    rel(_V9_ROOT / 'tests' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'acme-billing' / 'python' / 'src'),
                ],
                'pythonVersion': '3.13',
                'typeCheckingMode': 'strict',
                'reportMissingModuleSource': False,
            }
        ),
        encoding='utf-8',
    )
    v9_res = subprocess.run(
        [str(pyright_bin), '-p', str(cfg_path)],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert v9_res.returncode == 0, f'v9 pyright failed:\n{v9_res.stdout}\n{v9_res.stderr}'
