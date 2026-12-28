"""A text that installs or pins a client names its package, not its import name.

The three clients publish `perennial-engine` on PyPI, crates.io and npm. `perennial` is the import name and the crate
name in code, and on each registry the package of someone else. A dependency line or an install command with
`perennial` asks for that other package; in the release workflow, uv refuses the wheel.
"""

from __future__ import annotations

import json
import re
import subprocess
import tomllib
from pathlib import Path
from typing import Final

import pytest

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
RELEASE_WORKFLOW: Final[Path] = REPOSITORY / '.github' / 'workflows' / 'release.yml'
PYTHON_PROJECT: Final[Path] = REPOSITORY / 'clients' / 'python' / 'pyproject.toml'
RUST_CLIENT: Final[Path] = REPOSITORY / 'clients' / 'rust' / 'perennial' / 'Cargo.toml'
TYPESCRIPT_CLIENT: Final[Path] = REPOSITORY / 'clients' / 'typescript' / 'perennial' / 'package.json'
IMPORT_NAME: Final[str] = 'perennial'
# The texts that users copy from: docs pages, READMEs, changelogs and the skill files that ship in the packages.
TEXT_SUFFIXES: Final[tuple[str, ...]] = ('.md', '.mdx')
# A requirement with a local wheel in a workflow: `"<name>[<extras>] @ file://...`.
WHEEL_REQUIREMENT: Final[re.Pattern[str]] = re.compile(r'"([A-Za-z0-9._-]+)(?:\[[^\]]*\])? @ file://')
# Each form in which a text names a package to install or to pin, with the import name in the place of the package.
WRONG_FORMS: Final[tuple[tuple[str, re.Pattern[str]], ...]] = (
    ('a Python range', re.compile(r'`perennial(?:\[[^\]]*\])?(?:~=|==|>=|<=|!=)')),
    ('a Cargo dependency', re.compile(r'(?:^|`)\s*perennial\s*=\s*["{]', re.MULTILINE)),
    (
        'an install command',
        re.compile(
            r'\b(?:pip install|uv add|uv pip install|cargo add|npm install|bun add|pnpm add|yarn add)'
            r'(?: +-\S+)* +perennial(?=[\s`"\'\[]|$)',
            re.MULTILINE,
        ),
    ),
    ('an npm dependency', re.compile(r'"perennial"\s*:\s*"[~^0-9]')),
)


def test_the_three_clients_publish_one_package_name() -> None:
    python_name = tomllib.loads(PYTHON_PROJECT.read_text(encoding='utf-8'))['project']['name']
    rust = tomllib.loads(RUST_CLIENT.read_text(encoding='utf-8'))
    typescript_name = json.loads(TYPESCRIPT_CLIENT.read_text(encoding='utf-8'))['name']
    assert {python_name, rust['package']['name'], typescript_name} == {'perennial-engine'}
    assert rust['lib']['name'] == IMPORT_NAME


def test_the_release_workflow_installs_each_wheel_by_its_package_name() -> None:
    python_name = tomllib.loads(PYTHON_PROJECT.read_text(encoding='utf-8'))['project']['name']
    names = WHEEL_REQUIREMENT.findall(RELEASE_WORKFLOW.read_text(encoding='utf-8'))
    assert names, f'{RELEASE_WORKFLOW.name}: no requirement with a local wheel'
    assert set(names) == {python_name}, f'{RELEASE_WORKFLOW.name}: wheel requirements name {sorted(set(names))}'


def tracked_texts() -> list[str]:
    """The tracked docs, READMEs, changelogs and skill files, as paths from the repository root."""
    listed = subprocess.run(
        ['git', '-C', str(REPOSITORY), 'ls-files', '-z', '--', *(f'*{suffix}' for suffix in TEXT_SUFFIXES)],
        check=True,
        capture_output=True,
    )
    return sorted(path for path in listed.stdout.decode('utf-8').split('\0') if path)


def wrong_forms_in(text: str) -> list[str]:
    """The forms in `text` that name the import name as a package, each with its line."""
    found: list[str] = []
    for form, pattern in WRONG_FORMS:
        for match in pattern.finditer(text):
            line = text.count('\n', 0, match.start()) + 1
            found.append(f'{form} on line {line}: {match.group(0).strip()!r}')
    return found


def test_there_are_texts_to_read() -> None:
    assert 'README.md' in tracked_texts()


@pytest.mark.parametrize(
    ('text', 'form'),
    [
        ('`perennial~=0.9.0`', 'a Python range'),
        ('`perennial = "~0.9.0"`', 'a Cargo dependency'),
        ('perennial = { version = "0.9" }\n', 'a Cargo dependency'),
        ('pip install perennial\n', 'an install command'),
        ('cargo add perennial\n', 'an install command'),
        ('"perennial": "~0.9.0"', 'an npm dependency'),
    ],
)
def test_each_wrong_form_is_found(text: str, form: str) -> None:
    assert [found.split(' on line ')[0] for found in wrong_forms_in(text)] == [form]


@pytest.mark.parametrize(
    'text',
    [
        '`perennial-engine~=0.9.0`',
        '`perennial-engine = "~0.9.0"`',
        'cargo add perennial-engine\n',
        'pip install perennial-engine\n',
        '"perennial-engine": "~0.9.0"',
        'use perennial::Client;',
        'import perennial',
    ],
)
def test_a_text_with_the_package_name_passes(text: str) -> None:
    assert wrong_forms_in(text) == []


def test_no_text_installs_or_pins_the_import_name() -> None:
    wrong = {
        path: found
        for path in tracked_texts()
        if (found := wrong_forms_in((REPOSITORY / path).read_text(encoding='utf-8')))
    }
    assert wrong == {}
