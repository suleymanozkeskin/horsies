"""The code blocks of the agent skill files type-check (pyright strict) and run on the test runtime."""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest

from tests.conftest import create_temp_database, drop_temp_database
from tests.skill_examples import (
    Alone,
    Chained,
    Run,
    Skip,
    SkillModule,
    all_modules,
    build_modules,
    extract_blocks,
    parse_marker,
    skill_pages,
    write_modules,
    pyright_errors,
)
from tests import environment

MODULES = all_modules()


def _load(module: SkillModule, folder: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module.name, folder / f'{module.name}.py')
    assert spec is not None and spec.loader is not None
    loaded = importlib.util.module_from_spec(spec)
    sys.modules[module.name] = loaded
    spec.loader.exec_module(loaded)
    return loaded


def test_there_are_skill_pages_with_python_blocks() -> None:
    assert [page.name for page in skill_pages()] == ['SKILL.md', 'configs.md', 'monitoring.md', 'tasks.md', 'workflows.md']
    assert MODULES, 'no python block in the skill files'


def test_every_skill_block_type_checks_in_strict_mode(tmp_path: Path) -> None:
    write_modules(MODULES, tmp_path)
    assert pyright_errors(MODULES, tmp_path) == []


@pytest.mark.parametrize('module', MODULES, ids=[module.name for module in MODULES])
def test_every_skill_module_imports_and_its_run_blocks_pass(module: SkillModule, tmp_path: Path) -> None:
    write_modules([module], tmp_path)
    admin_url, db_name, db_url = create_temp_database()
    previous = environment.optional_variable('DATABASE_URL')
    os.environ['DATABASE_URL'] = db_url
    try:
        loaded = _load(module, tmp_path)
        members = dict(inspect.getmembers(loaded))
        for name in module.run_names:
            run = members[name]
            assert inspect.iscoroutinefunction(run), f'{module.name}.{name} is not an async function'
            asyncio.run(run(db_url))
    finally:
        if previous is None:
            del os.environ['DATABASE_URL']
        else:
            os.environ['DATABASE_URL'] = previous
        drop_temp_database(admin_url, db_name)


def test_markers_are_read_as_written() -> None:
    assert parse_marker('alone', 'p.md', 1) == Alone()
    assert parse_marker('run run_it', 'p.md', 1) == Run('run_it')
    skip = parse_marker('skip partial -- fragment of a function above', 'p.md', 1)
    assert isinstance(skip, Skip) and skip.reason == 'fragment of a function above'


@pytest.mark.parametrize('marker', ['skip', 'skip partial', 'skip other -- reason', 'run Bad Name', 'nothing'])
def test_a_bad_marker_is_refused(marker: str) -> None:
    with pytest.raises(ValueError):
        parse_marker(marker, 'p.md', 1)


def test_a_marker_without_a_fence_and_an_open_fence_are_refused() -> None:
    with pytest.raises(ValueError, match='no python fence'):
        extract_blocks('p.md', '<!-- check: alone -->\n\ntext\n')
    with pytest.raises(ValueError, match='never closed'):
        extract_blocks('p.md', '```python\nx = 1\n')


def test_blocks_chain_into_one_module_and_alone_and_skip_stay_out() -> None:
    page = (
        '```python\nA = 1\n```\n\n<!-- check: alone -->\n```python\nB = 2\n```\n\n'
        '<!-- check: skip elided -- shortened -->\n```python\nC = 3\n```\n\n```python\nD = A\n```\n'
    )
    modules = build_modules('p.md', extract_blocks('p.md', page))
    assert [module.source for module in modules] == ['A = 1\nD = A\n', 'B = 2\n']
    assert isinstance(extract_blocks('p.md', page)[0].mode, Chained)
