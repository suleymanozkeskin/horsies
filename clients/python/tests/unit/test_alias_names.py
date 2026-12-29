"""Each `type` alias of the package can be read at run time: its module binds every name that the alias uses.

A name that a module imports only under `TYPE_CHECKING` is not there at run time, and reading `alias.__value__` then
raises `NameError`. The type checkers do not see that.
"""

from __future__ import annotations

import ast
import builtins
from typing import Final, TypeAliasType, get_args

import perennial
import pytest
from source_scan_support import library_source_files, relative_name

ANNOTATION_ONLY: Final[frozenset[tuple[str, str]]] = frozenset(
    {
        ('core/telemetry.py', '_CountedSend'),
        ('core/telemetry.py', '_CountedStart'),
        ('core/wire_reads.py', 'StepReadDefinition'),
        ('core/worker/child_main.py', 'AppParts'),
    }
)
"""Internal aliases that stand only in annotations. Nothing reads their value, so their modules do not import the names."""


def _late_names(node: ast.Assign | ast.AnnAssign) -> set[str]:
    """The names that `bind_runtime_names` binds: the second part of each pair of `_LATE_NAMES`."""
    assert node.value is not None
    pairs: tuple[tuple[str, tuple[str, ...]], ...] = ast.literal_eval(node.value)
    return {name for _, names in pairs for name in names}


def _names_bound_at_run_time(tree: ast.Module) -> set[str]:
    """The names that the top level of a module binds. A block under `if TYPE_CHECKING:` binds none."""
    bound = set(dir(builtins))
    for node in tree.body:
        match node:
            case ast.Import(names=names) | ast.ImportFrom(names=names):
                bound |= {(alias.asname or alias.name).partition('.')[0] for alias in names}
            case ast.ClassDef(name=name) | ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name):
                bound.add(name)
            case ast.TypeAlias(name=ast.Name(id=name)):
                bound.add(name)
            case ast.Assign(targets=[ast.Name(id='_LATE_NAMES')]) | ast.AnnAssign(target=ast.Name(id='_LATE_NAMES')):
                bound |= _late_names(node)
            case ast.Assign(targets=targets):
                bound |= {target.id for target in targets if isinstance(target, ast.Name)}
            case ast.AnnAssign(target=ast.Name(id=name)):
                bound.add(name)
            case _:
                pass
    return bound


def _names_missing_in_aliases(source: str) -> dict[str, set[str]]:
    """Each top-level alias of a module that uses a name which the module does not bind at run time, with those names."""
    tree = ast.parse(source)
    bound = _names_bound_at_run_time(tree)
    missing: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.TypeAlias):
            continue
        parameters = {part.name for part in node.type_params if isinstance(part, ast.TypeVar | ast.TypeVarTuple | ast.ParamSpec)}
        used = {part.id for part in ast.walk(node.value) if isinstance(part, ast.Name)}
        if used - parameters - bound:
            missing[node.name.id] = used - parameters - bound
    return missing


def test_each_alias_of_the_package_has_its_names_at_run_time() -> None:
    found = {
        (relative_name(path), alias): names
        for path in library_source_files()
        if path.suffix == '.py'
        for alias, names in _names_missing_in_aliases(path.read_text(encoding='utf-8')).items()
    }
    assert {place: names for place, names in found.items() if place not in ANNOTATION_ONLY} == {}
    assert ANNOTATION_ONLY - found.keys() == set(), 'an entry of ANNOTATION_ONLY that is not needed any more'


def test_the_scan_names_an_import_for_the_type_checker_only() -> None:
    source = (
        'from typing import TYPE_CHECKING\n'
        'from uuid import UUID\n'
        'if TYPE_CHECKING:\n'
        '    from datetime import datetime\n'
        'type Found[T] = list[T] | datetime | UUID | None\n'
        'type Page = Found[int]\n'
    )
    assert _names_missing_in_aliases(source) == {'Found': {'datetime'}}


@pytest.mark.parametrize(
    'alias',
    [
        perennial.TaskStepReadEnd,
        perennial.DurableFunctionStepReadEnd,
        perennial.GraphStepReadEnd,
        perennial.SignalWaitStepReadEnd,
    ],
    ids=lambda alias: alias.__name__,
)
def test_an_end_of_a_read_step_expands_at_run_time(alias: TypeAliasType) -> None:
    assert get_args(alias.__value__)
