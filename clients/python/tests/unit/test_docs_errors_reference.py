"""The errors reference page of the website lists every code of the closed enums of the client."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[4]
SCRIPT: Final[Path] = REPOSITORY / 'website' / 'scripts' / 'errors_reference.py'


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location('errors_reference', SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_page_lists_every_code_of_the_client_enums() -> None:
    module = load_script()
    assert module.check_structure(module.PAGE.read_text()) == []


def test_a_page_without_a_code_of_the_client_is_reported() -> None:
    module = load_script()
    page = module.PAGE.read_text().replace('`QUARANTINE_NOT_CURRENT`', '`X`')
    first_code = next(iter(module.r.BuiltInCode)).value
    page = page.replace(f'| `{first_code}` |', '| `NOT_A_CODE` |', 1)
    problems = module.check_structure(page)
    assert any('BuiltInCode' in line and first_code in line for line in problems)
