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
def _root_file_of(package: str, integration_test: str | None) -> Path | None:
    """The file in which the module paths of a package start: its library, or one of its integration tests."""
    for manifest in REPOSITORY.rglob('Cargo.toml'):
        if {'target', 'node_modules', '.venv'} & set(manifest.parts):
            continue
        if tomllib.loads(manifest.read_text(encoding='utf-8')).get('package', {}).get('name') == package:
            folder = manifest.parent
            return folder / 'src' / 'lib.rs' if integration_test is None else folder / 'tests' / f'{integration_test}.rs'
    return None


def _files_of_module(root: Path, module: list[str]) -> list[Path]:
    """The files that can hold the items of `module`, from the `mod` declarations on the way to it."""
    files = [root]
    for name in module:
        found: list[Path] = []
        for file in files:
            text = file.read_text(encoding='utf-8')
            folder = file.parent if file.name in ('lib.rs', 'mod.rs') or file == root else file.with_suffix('')
            if re.search(rf'\bmod {name}\s*\{{', text):
                found.append(file)
            for path in re.findall(rf'#\[path = "([^"]+)"\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))? )?mod {name};', text):
                found += [file.parent / path, folder / path]
            if re.search(rf'\bmod {name};', text):
                found += [folder / f'{name}.rs', folder / name / 'mod.rs']
        files = [file for file in dict.fromkeys(found) if file.is_file()]
    return files


def _missing_tests(command: str) -> list[str]:
    """The tests that `command` names and that do not stand where it names them. With `--exact`, cargo runs nothing for a
    test that moved to another module, and passes. A filter with no `--exact` is not judged."""
    in_python = re.findall(r'([\w/.-]+\.py)::(\w+)', command)
    if in_python:
        return [
            f'{file}::{name}'
            for file, name in in_python
            if not (REPOSITORY / file).is_file()
            or re.search(rf'\bdef {name}\b', (REPOSITORY / file).read_text(encoding='utf-8')) is None
        ]
    package = re.search(r'cargo test .*?-p (\S+)', command)
    if '--exact' not in command or package is None:
        return []
    integration_test = re.search(r'--test (\S+)', command)
    root = _root_file_of(package[1], integration_test[1] if integration_test else None)
    paths = re.findall(r'(?<![\w/.])(?:\w+::)+\w+', command)
    if root is None or not root.is_file():
        return paths
    return [
        path
        for path in paths
        for *module, name in [path.split('::')]
        if not any(re.search(rf'\bfn {name}\b', file.read_text(encoding='utf-8')) for file in _files_of_module(root, module))
    ]


@pytest.mark.parametrize(('check_file', 'check'), _checks(), ids=lambda value: value['id'] if isinstance(value, dict) else value)
def test_a_check_names_tests_that_exist(check_file: str, check: dict[str, object]) -> None:
    missing = _missing_tests(str(check['command']))
    assert missing == [], f'{check_file}: {check["id"]} runs tests that do not exist: {missing}'
