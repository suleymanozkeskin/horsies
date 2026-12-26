"""The generators reproduce the committed generated files: those of the Python client, and those of the specification."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

PYTHON_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = PYTHON_ROOT.parents[1]
SPEC_ROOT = REPO_ROOT / 'spec'
SPEC_STUBS = SPEC_ROOT / 'python' / 'horsies'
SPEC_GENERATORS = tuple(sorted(path.relative_to(SPEC_ROOT).as_posix() for path in SPEC_ROOT.rglob('gen_*.py')))
TOOLS = PYTHON_ROOT / 'tools'
GENERATED_FILES = (
    '_reasons.py', '_outcomes.py', '_codes.py', '_transaction_codes.py', '_transaction_outcomes.py', '_app_calls.py',
    '_blocking_calls.py', '_context_calls.py',
)


def test_the_generators_reproduce_the_committed_files(tmp_path: Path) -> None:
    for generator in ('gen_outcome_types.py', 'gen_app_calls.py', 'gen_context_calls.py'):
        done = subprocess.run(
            [sys.executable, str(TOOLS / generator), str(SPEC_STUBS), str(tmp_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert done.returncode == 0, (generator, done.stderr)
    for name in GENERATED_FILES:
        assert (tmp_path / name).read_text() == (PYTHON_ROOT / 'horsies' / name).read_text(), name


def test_the_context_call_generator_reproduces_the_committed_file(tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, str(TOOLS / 'gen_context_calls.py'), str(SPEC_STUBS), str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    generated = (tmp_path / '_context_calls.py').read_text()
    committed = (PYTHON_ROOT / 'horsies' / '_context_calls.py').read_text()
    assert generated == committed


def test_the_search_finds_the_generators_of_the_specification() -> None:
    assert {
        'rust/tools/gen_blocking.py',
        'rust/tools/gen_code_sets.py',
        'tools/gen_blocking.py',
        'tools/gen_capability_table.py',
        'tools/gen_code_sets.py',
        'typescript/gen_code_sets.py',
    } <= set(SPEC_GENERATORS)


@pytest.mark.parametrize('generator', SPEC_GENERATORS)
def test_the_generated_files_of_the_specification_are_current(generator: str) -> None:
    """The fix of a red case is a run of the generator with no argument."""
    done = subprocess.run(
        [sys.executable, '-I', str(SPEC_ROOT / generator), '--check'],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, (generator, done.stdout, done.stderr)
