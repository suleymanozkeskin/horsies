"""`horsies.sets` holds the exact sets of the calls of a caller transaction, and the root of the package does not."""

from __future__ import annotations

import ast
from typing import TypeAliasType, get_args, get_origin

import horsies
from horsies import sets
from tests.spec_paths import SPEC_ROOT

_STUBS = SPEC_ROOT / 'python' / 'horsies'


def _aliases_of(stub: str) -> set[str]:
    tree = ast.parse((_STUBS / stub).read_text(encoding='utf-8'))
    return {node.name.id for node in tree.body if isinstance(node, ast.TypeAlias)}


def test_the_module_exports_the_names_of_the_spec_and_no_other() -> None:
    assert set(sets.__all__) == _aliases_of('_transaction_codes.pyi') | _aliases_of('_transaction_outcomes.pyi')


def test_the_root_exports_no_name_of_the_module() -> None:
    assert set(sets.__all__) & set(horsies.__all__) == set()


def test_each_set_expands_at_run_time() -> None:
    """The codec expands an alias by `__value__`, which reads each name that the alias uses."""
    for name in sets.__all__:
        # kein-slop: ignore[no-dynamic-getattr] -- `__all__` lists the names that the module exports
        alias = getattr(sets, name)
        assert isinstance(alias, TypeAliasType), name
        assert get_args(alias.__value__), name


def test_a_set_names_the_outcomes_of_the_root() -> None:
    members = {get_origin(member) or member for member in get_args(sets.TxSendOutcome.__value__)}
    assert members == {horsies.SentOnCommit, horsies.NotSent}
