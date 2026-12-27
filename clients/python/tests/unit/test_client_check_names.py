"""`resolve_name`: the object that a written name means in a body, and how often the check reads the bytecode of a body."""

from __future__ import annotations

import inspect
from collections.abc import Callable

import pytest
from horsies.core.client_checks.names import resolve_name

MODULE_VALUE = object()


def _reads_names() -> object:
    return MODULE_VALUE, len


def _has_a_nested_body() -> Callable[[], object]:
    def nested() -> object:
        return len

    return nested


class _Owner:
    def method(self) -> object:
        return MODULE_VALUE, len


def _with_a_closure() -> tuple[Callable[[], object], object]:
    held = object()

    def body() -> object:
        return held

    return body, held


def _with_an_empty_cell() -> Callable[[], object]:
    later = object()

    def body() -> object:
        return later, MODULE_VALUE, len

    del later
    return body


def test_a_closure_name_is_the_value_of_its_cell() -> None:
    body, held = _with_a_closure()
    assert resolve_name('held', body) is held


@pytest.mark.parametrize('body', [_reads_names, _Owner().method], ids=['function', 'method'])
def test_a_global_and_a_builtin_of_the_body_resolve(body: Callable[[], object]) -> None:
    assert resolve_name('MODULE_VALUE', body) is MODULE_VALUE
    assert resolve_name('len', body) is len


def test_a_name_that_is_nowhere_gives_none() -> None:
    assert resolve_name('no_such_name', _reads_names) is None


def test_a_builtin_that_only_a_nested_body_loads_gives_none() -> None:
    assert resolve_name('len', _has_a_nested_body) is None


def test_a_body_with_an_empty_cell_resolves_through_its_globals_only() -> None:
    body = _with_an_empty_cell()
    assert resolve_name('MODULE_VALUE', body) is MODULE_VALUE
    assert resolve_name('later', body) is None
    assert resolve_name('len', body) is None


def test_a_callable_without_python_code_has_no_names() -> None:
    assert resolve_name('MODULE_VALUE', len) is None


def test_only_a_name_that_can_be_a_builtin_reads_the_bytecode(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[object] = []
    read = inspect.getclosurevars

    def counted(body: Callable[..., object]) -> inspect.ClosureVars:
        reads.append(body)
        return read(body)

    monkeypatch.setattr(inspect, 'getclosurevars', counted)
    body, _ = _with_a_closure()
    resolve_name('held', body)
    resolve_name('MODULE_VALUE', _reads_names)
    resolve_name('no_such_name', _reads_names)
    assert reads == []
    resolve_name('len', _reads_names)
    assert reads == [_reads_names]
