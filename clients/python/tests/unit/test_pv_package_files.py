"""The agent skill that the wheel ships: its folder shape, its frontmatter and its package data."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

PYTHON_ROOT = Path(__file__).resolve().parents[2]
SKILLS = PYTHON_ROOT / 'perennial' / '.agents' / 'skills'
SKILL = SKILLS / 'perennial'
REFERENCE_FILES = ('configs.md', 'monitoring.md', 'tasks.md', 'workflows.md')


def test_the_skill_file_starts_with_the_frontmatter_that_agent_tools_read() -> None:
    lines = (SKILL / 'SKILL.md').read_text().splitlines()
    assert lines[0] == '---'
    closing = lines.index('---', 1)
    front = {line.split(':', 1)[0]: line.split(':', 1)[1].strip() for line in lines[1:closing] if ':' in line}
    assert front['name'] == 'perennial'
    assert 'import perennial' in front['description'] and len(front['description']) > 40


@pytest.mark.parametrize('name', REFERENCE_FILES)
def test_a_reference_file_of_the_skill_has_no_frontmatter(name: str) -> None:
    assert not (SKILL / name).read_text().startswith('---')


def test_the_skills_folder_holds_only_the_folder_perennial() -> None:
    assert sorted(path.name for path in SKILLS.iterdir() if path.name != '__pycache__') == ['perennial']
    assert sorted(path.name for path in SKILL.iterdir()) == sorted(['SKILL.md', *REFERENCE_FILES])


def test_the_include_pattern_of_the_package_covers_every_skill_file_in_the_wheel_and_the_sdist() -> None:
    maturin = tomllib.loads((PYTHON_ROOT / 'pyproject.toml').read_text())['tool']['maturin']
    patterns = [entry for entry in maturin['include'] if entry['path'].startswith('perennial/.agents/')]
    assert patterns and all(set(entry['format']) == {'sdist', 'wheel'} for entry in patterns)
    covered = {path.name for entry in patterns for path in PYTHON_ROOT.glob(entry['path'])}
    on_disk = {path.name for path in (PYTHON_ROOT / 'perennial' / '.agents').rglob('*') if path.is_file()}
    assert on_disk == covered


def test_the_packaged_skill_names_no_call_that_the_specification_does_not_have() -> None:
    removed = ('@app.task', 'TaskError', 'TaskOutcome')
    text = '\n'.join(path.read_text() for path in SKILL.glob('*.md'))
    assert [name for name in removed if name in text] == []


def test_the_contributor_documentation_standard_is_not_package_data() -> None:
    packaged = sorted(path.name for path in (PYTHON_ROOT / 'perennial').rglob('DOCUMENTATION_STANDARD.md'))
    assert packaged == []
    assert (PYTHON_ROOT.parents[1] / 'DOCUMENTATION_STANDARD.md').is_file()
