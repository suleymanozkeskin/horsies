"""A pytest plugin: `import perennial` works with the source folder alone, without the compiled module `perennial._core`.

The tests of the texts read only enums and constants of the client. So they need no build, and a change of a docs page is
checked in seconds. Each name of the compiled module is an empty class here: a test that calls the engine does not belong to them.

    PYTHONPATH=clients/python/tests/texts uv run --no-project --with pytest --with pydantic python -m pytest -p without_the_module ...
"""

from __future__ import annotations

import runpy
import sys
import types
from pathlib import Path
from typing import Any

PACKAGE = Path(__file__).resolve().parents[2] / 'perennial'


class EmptyClass(type):
    """A class with every attribute: each is an empty class again."""

    def __getattr__(cls, name: str) -> Any:
        if name.startswith('__'):
            raise AttributeError(name)
        return empty_class(name)


def empty_class(name: str) -> EmptyClass:
    def take_anything(self: object, *_arguments: object, **_options: object) -> None:
        return None

    return EmptyClass(name, (), {'__init__': take_anything})


class EmptyModule(types.ModuleType):
    def __getattr__(self, name: str) -> Any:
        if name.startswith('__'):
            raise AttributeError(name)
        value = empty_class(name)
        setattr(self, name, value)
        return value


module = EmptyModule('perennial._core')
module.__file__ = str(PACKAGE / '_core.pyi')
# The client refuses a module of another build. This one stands for the module of the source folder.
module.build_text = lambda: runpy.run_path(str(PACKAGE / '_build_text.py'))['BUILD_TEXT']
sys.modules['perennial._core'] = module
sys.path.insert(0, str(PACKAGE.parent))
