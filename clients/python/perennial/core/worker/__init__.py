"""The entry points of a worker child process and of the preload process of a Linux worker."""

from __future__ import annotations

import functools
import importlib
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from types import CoroutineType, FunctionType, MethodType
from typing import TYPE_CHECKING, final

from perennial._reasons import PerennialDefect

if TYPE_CHECKING:
    from perennial._app import InvalidConfig


@final
@dataclass(frozen=True, slots=True)
class LoadedObject:
    """The object that the locator names, or the app that the function of the locator created."""

    # SAFETY: a locator names an object of any type; each reader checks its class and refuses another one.
    value: object


@final
@dataclass(frozen=True, slots=True)
class AppRefused:
    """The function of the locator gave the `Err` of `create`."""

    refusal: InvalidConfig


@final
@dataclass(frozen=True, slots=True)
class NoCreateResult:
    """The function of the locator did not return the result of `create`."""

    returned_type: str

    @property
    def text(self) -> str:
        return (
            f'the function of the locator returned {self.returned_type}; '
            'it must return the result of AsyncPerennial.create or Perennial.create'
        )


type LoadedApp = LoadedObject | AppRefused | NoCreateResult


# SAFETY: a function of the user returns a value of any type; `app_of` checks it.
@functools.lru_cache(maxsize=1)
def _answer_of(build: Callable[[], object]) -> object:
    """What `build` returned. One process calls the function of its locator once: a child that a preload process forked has
    the app that the preload process built. An exception of `build` leaves this function, and the next call runs it again."""
    return build()


# SAFETY: `named` is what the locator of the user names, of any type.
def app_of(named: object) -> LoadedApp:
    """The app that the function `named` creates; an object that is no function stays as it is.

    A function is called with no argument. An exception that it raises leaves this function, as one of the import does."""
    from perennial._app import AsyncPerennial, InvalidConfig
    from perennial._blocking import Perennial
    from perennial._outcomes import Err, Ok

    if not isinstance(named, (FunctionType, MethodType)):
        return LoadedObject(named)
    answer = _answer_of(named)
    match answer:
        case Ok(AsyncPerennial() | Perennial() as app):
            return LoadedObject(app)
        case Err(InvalidConfig() as refusal):
            return AppRefused(refusal)
        case CoroutineType():
            answer.close()
            return NoCreateResult('a coroutine')
        case _:
            return NoCreateResult(type(answer).__name__)


def load_app_object(locator: str) -> object:
    """The object that `'module.path:attr'` or `'module.path'` names, after the import of its module. `app_of` calls it when
    it is a function."""
    if not locator:
        raise PerennialDefect('worker', 'the app locator is empty')
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    if ':' in locator:
        mod_name, attr_path = locator.split(':', 1)
    else:
        mod_name, attr_path = locator, 'app'
    mod = importlib.import_module(mod_name)
    obj: object = mod
    for part in attr_path.split('.'):
        # kein-slop: ignore[no-dynamic-getattr] -- the locator names the attribute path of the app object
        obj = getattr(obj, part)
    return obj
