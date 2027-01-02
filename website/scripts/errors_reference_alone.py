"""Runs errors_reference.py without the native module of the Python client: `errors_reference_alone.py --check | --write [...]`.

The page needs only enums and texts of the client, and they are Python. But the client loads its native module, and that
module contains the core: its compile takes minutes. So the client gets a stand-in for the module here.

The stand-in serves the import of the client and nothing else. After the import it is closed: a page that reads, calls or
prints anything of it stops with `StandInRead`, which names what was read. Such a page needs the real module: then run
errors_reference.py with the Python of the client.

Needs `pydantic`, which the client imports. The arguments and the exit codes are those of errors_reference.py.
"""

from __future__ import annotations

import importlib
import runpy
import sys
import types
from pathlib import Path
from typing import NoReturn

REPOSITORY = Path(__file__).resolve().parents[2]
PACKAGE = REPOSITORY / 'clients/python/perennial'
# What the page imports from the client. They load the native module.
OF_THE_CLIENT = ('perennial._app', 'perennial._reasons', 'perennial._catalog.catalog')


class StandInRead(RuntimeError):
    """The page read something of the native module, and only a stand-in is there."""


class StandIn(type):
    """A name of the native module: a class that the client can name in its own definitions."""

    closed = False

    def __getattr__(cls, name: str) -> StandIn:
        if name.startswith('__'):
            raise AttributeError(name)
        return stand_in(f'{cls.__name__}.{name}')

    def __getattribute__(cls, name: str) -> object:
        if StandIn.closed and not name.startswith('__'):
            refuse(f'{type.__getattribute__(cls, "__name__")}.{name}')
        return type.__getattribute__(cls, name)

    def __call__(cls, *values: object, **named: object) -> object:
        if StandIn.closed:
            refuse(f'{cls.__name__}()')
        return type.__call__(cls)

    def __str__(cls) -> str:
        refuse(f'the text of {cls.__name__}')

    __repr__ = __str__
    __iter__ = __str__


def refuse(what: str) -> NoReturn:
    raise StandInRead(f'the page of the errors read {what} of the native module, and this run has only a stand-in for it')


def stand_in(name: str) -> StandIn:
    return StandIn(name, (), {})


class NativeModule(types.ModuleType):
    def __getattr__(self, name: str) -> StandIn:
        if name.startswith('__'):
            raise AttributeError(name)
        if StandIn.closed:
            refuse(name)
        self.__dict__[name] = stand_in(name)
        return self.__dict__[name]


def load_the_client() -> None:
    """Imports the modules of the client that the page uses, and closes the stand-in."""
    package = types.ModuleType('perennial')
    package.__path__ = [str(PACKAGE)]
    package.__file__ = str(PACKAGE / '__init__.py')
    sys.modules['perennial'] = package
    native = NativeModule('perennial._core')
    sys.modules['perennial._core'] = native
    package.__dict__['_core'] = native
    for name in OF_THE_CLIENT:
        importlib.import_module(name)
    StandIn.closed = True


if __name__ == '__main__':
    load_the_client()
    page = REPOSITORY / 'website/scripts/errors_reference.py'
    sys.argv[0] = str(page)
    runpy.run_path(str(page), run_name='__main__')
