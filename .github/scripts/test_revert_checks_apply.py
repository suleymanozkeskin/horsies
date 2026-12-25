"""Every revert check names an existing file, a `find` text that occurs exactly once in it, and tests that exist.

A test filter that matches nothing runs no test and passes, so a renamed test would leave its check without a proof.
"""

from __future__ import annotations

import re
import tomllib
from functools import cache
from pathlib import Path

import group_verify
import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
CHECK_FILES = ('ci/revert-checks.toml', 'ci/revert-checks-merged.toml')


def _checks() -> list[tuple[str, dict[str, object]]]:
    found: list[tuple[str, dict[str, object]]] = []
    for check_file in CHECK_FILES:
        document = tomllib.loads((REPOSITORY / check_file).read_text(encoding='utf-8'))
        found.extend((check_file, check) for check in document.get('check', []))
    return found


def test_the_check_files_hold_checks() -> None:
    assert len(_checks()) > 0


def test_the_program_that_runs_the_checks_reads_the_file() -> None:
    """One entry that it refuses stops every revert check."""
    match group_verify.load_checks(REPOSITORY / 'ci/revert-checks.toml'):
        case group_verify.Ok(value=checks):
            assert len(checks) > 0
        case group_verify.Err(error=errors):
            pytest.fail('\n'.join(f'{error.subject}: {error.cause}' for error in errors))


@pytest.mark.parametrize(('check_file', 'check'), _checks(), ids=lambda value: value['id'] if isinstance(value, dict) else value)
def test_a_check_names_an_existing_file_and_a_find_text_that_occurs_once(check_file: str, check: dict[str, object]) -> None:
    target = REPOSITORY / str(check['file'])
    assert target.is_file(), f'{check_file}: {check["id"]} names {check["file"]}, which does not exist'
    count = target.read_text(encoding='utf-8').count(str(check['find']))
    assert count == 1, f'{check_file}: {check["id"]} find text occurs {count} times in {check["file"]}'


@cache
def _rust_functions() -> frozenset[str]:
    """The name of every function in the Rust sources of the workspace."""
    folders = ('core', 'clients', 'tools', 'faults')
    sources = (path for folder in folders for path in (REPOSITORY / folder).rglob('*.rs') if 'target' not in path.parts)
    return frozenset(name for path in sources for name in re.findall(r'\bfn (\w+)', path.read_text(encoding='utf-8')))


def _missing_tests(command: str) -> list[str]:
    """The tests that `command` names and that no source has. A filter of `cargo test` that is a module is not judged."""
    in_python = re.findall(r'([\w/.-]+\.py)::(\w+)', command)
    if in_python:
        return [
            f'{file}::{name}'
            for file, name in in_python
            if not (REPOSITORY / file).is_file()
            or re.search(rf'\bdef {name}\b', (REPOSITORY / file).read_text(encoding='utf-8')) is None
        ]
    if '--exact' not in command:
        return []
    paths = re.findall(r'(?<![\w/.])(?:\w+::)+(\w+)', command)
    return [name for name in paths if name not in _rust_functions()]


@pytest.mark.parametrize(('check_file', 'check'), _checks(), ids=lambda value: value['id'] if isinstance(value, dict) else value)
def test_a_check_names_tests_that_exist(check_file: str, check: dict[str, object]) -> None:
    missing = _missing_tests(str(check['command']))
    assert missing == [], f'{check_file}: {check["id"]} runs tests that do not exist: {missing}'
