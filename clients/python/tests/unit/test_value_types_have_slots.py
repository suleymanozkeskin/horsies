"""An instance of a public type of the package has no `__dict__`: a program can hold many of them, and the dict of one can
take more memory than its fields. The types are the ones that the public modules export, so a new type is in the test."""

from __future__ import annotations

import enum
import importlib
import inspect
import pkgutil
from collections.abc import Iterator
from dataclasses import dataclass, is_dataclass
from types import ModuleType
from typing import is_protocol

import pytest

import perennial


def _public_modules() -> Iterator[ModuleType]:
    """The package, and each module of it that a program imports: its name has no leading underscore, and it lists what it
    exports."""
    yield perennial
    for found in pkgutil.iter_modules(perennial.__path__, 'perennial.'):
        if not found.name.startswith('perennial._') and hasattr(module := importlib.import_module(found.name), '__all__'):
            yield module


def _may_have_a_dict(kind: type[object]) -> bool:
    """A member of an enum is made once. An exception has the dict of `BaseException`. A protocol makes no instance."""
    return issubclass(kind, (enum.Enum, BaseException)) or is_protocol(kind)


EXPORTED = {
    f'{module.__name__}.{name}': kind
    for module in _public_modules()
    for name in module.__all__
    if inspect.isclass(kind := inspect.getattr_static(module, name))
}


def _classes_that_give_a_dict(kind: type[object]) -> list[str]:
    return [base.__qualname__ for base in kind.__mro__ if '__dict__' in vars(base)]


def test_the_walk_finds_the_public_types() -> None:
    assert {'perennial.TaskRunId', 'perennial.TaskRunFacts', 'perennial.NotCompleted', 'perennial.Signal'} <= EXPORTED.keys()
    assert sum(is_dataclass(kind) for kind in EXPORTED.values()) > 100


@pytest.mark.parametrize('name', sorted(name for name, kind in EXPORTED.items() if not _may_have_a_dict(kind)))
def test_an_instance_of_a_public_type_has_no_dict(name: str) -> None:
    assert _classes_that_give_a_dict(EXPORTED[name]) == [], f'{name}: give the class `slots=True` or `__slots__`'


def test_a_signal_of_a_program_with_slots_has_no_dict() -> None:
    """The base classes of the package have no dict, so the slots of a class of the program take effect."""

    @perennial.signal('slots_signal', buffer_limit=1)
    @dataclass(frozen=True, slots=True)
    class Approved(perennial.Signal):
        by: str

    assert not hasattr(Approved(by='ops'), '__dict__')
    assert Approved(by='ops') == Approved(by='ops')
