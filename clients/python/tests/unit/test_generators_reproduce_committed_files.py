"""The Python generators reproduce the committed generated files from the spec stubs."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

PYTHON_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = PYTHON_ROOT.parents[1]
SPEC_STUBS = REPO_ROOT / 'spec' / 'python' / 'horsies'
TOOLS = PYTHON_ROOT / 'tools'
GENERATED_FILES = ('_reasons.py', '_outcomes.py', '_codes.py', '_app_calls.py', '_blocking_calls.py', '_context_calls.py')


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


def _without_the_overloads_of_the_async_wait_all(source: str) -> str:
    start = source.index('    @overload\n    async def wait_all[')
    return source[:start] + source[source.index('    async def wait_all(\n', start) :]


def test_the_context_call_generator_reproduces_the_committed_file(tmp_path: Path) -> None:
    """The one difference is the overloads of the async `wait_all`: the committed ones say that a wait on steps alone
    with no `until` gives no `TimeReached`, and the stub of the spec gives one wide form for each count of members."""
    done = subprocess.run(
        [sys.executable, str(TOOLS / 'gen_context_calls.py'), str(SPEC_STUBS), str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    generated = (tmp_path / '_context_calls.py').read_text()
    committed = (PYTHON_ROOT / 'horsies' / '_context_calls.py').read_text()
    assert _without_the_overloads_of_the_async_wait_all(generated) == _without_the_overloads_of_the_async_wait_all(committed)
