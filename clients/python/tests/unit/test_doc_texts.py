"""The doc texts of the client are the doc texts of the spec stubs."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

PYTHON_ROOT = Path(__file__).resolve().parents[2]
SPEC_STUBS = PYTHON_ROOT.parents[1] / 'spec' / 'python' / 'perennial'
PACKAGE = PYTHON_ROOT / 'perennial'
TOOL = PYTHON_ROOT / 'tools' / 'doc_texts.py'
# Engine tuning: the check compared 807 texts when this value was set. The margin lets a few public names go without
# a change here; a check that compares nothing, or only a part of the client, fails.
MINIMUM_COMPARED_TEXTS = 790


def _check(package: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(TOOL), '--check', str(SPEC_STUBS), str(package)],
        capture_output=True,
        text=True,
        check=False,
    )


def _compared(output: str) -> int:
    summary = output.strip().splitlines()[-1]
    return int(summary.removeprefix('doc_texts: ').split(' ', 1)[0])


def test_every_public_name_carries_the_text_of_the_spec() -> None:
    done = _check(PACKAGE)
    assert done.returncode == 0, done.stdout + done.stderr
    assert _compared(done.stdout) >= MINIMUM_COMPARED_TEXTS, done.stdout


def _planted(tmp_path: Path, module: str, old: str, new: str) -> str:
    """The output of the check on a copy of the package with one edit."""
    package = tmp_path / 'perennial'
    shutil.copytree(PACKAGE, package, ignore=shutil.ignore_patterns('__pycache__', '*.so'))
    source = (package / module).read_text()
    assert source.count(old) == 1, old
    (package / module).write_text(source.replace(old, new))
    done = _check(package)
    assert done.returncode == 1, done.stdout + done.stderr
    return done.stdout


def test_the_check_names_a_text_that_was_removed(tmp_path: Path) -> None:
    output = _planted(tmp_path, '_definitions.py', '        """Keeps the key after the run ends, also when the run failed, with no end."""\n', '')
    assert 'Once.forever  _definitions.py' in output and 'no text' in output, output


def test_the_check_names_a_text_with_another_word(tmp_path: Path) -> None:
    output = _planted(tmp_path, '_definitions.py', 'Keeps the key after the run ends', 'Holds the key after the run ends')
    assert 'Once.forever  _definitions.py' in output and 'another text' in output, output


def test_the_check_names_a_public_member_that_the_spec_does_not_have(tmp_path: Path) -> None:
    old = '    _keep: timedelta | None\n'
    output = _planted(tmp_path, '_definitions.py', old, old + '    extra: int\n')
    assert 'Once.extra' in output and 'no such definition in the stubs' in output, output
