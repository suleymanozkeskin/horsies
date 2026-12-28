"""The members that a body writes for `wait_first`: which paths mean `perennial.Named`, and which variable holds one member."""

from __future__ import annotations

import ast
from collections.abc import Callable, Mapping

from perennial.core.client_checks.names import names_bound_once


def local_paths_of_named(function_tree: ast.AST) -> frozenset[str]:
    """The written paths that mean `perennial.Named` through an import inside the body."""
    once = names_bound_once(function_tree)
    paths: set[str] = set()
    for node in ast.walk(function_tree):
        match node:
            case ast.ImportFrom(module='perennial', level=0, names=aliases):
                paths.update(alias.asname or alias.name for alias in aliases if alias.name == 'Named')
            case ast.Import(names=aliases):
                paths.update(f'{alias.asname or alias.name}.Named' for alias in aliases if alias.name == 'perennial')
            case _:
                pass
    return frozenset(path for path in paths if path.partition('.')[0] in once)


def members_in_variables(function_tree: ast.AST, is_member: Callable[[ast.expr], bool]) -> Mapping[str, ast.Call]:
    """The variables that the body binds one time, to a call that `is_member` accepts, each with that call."""
    once = names_bound_once(function_tree)
    held: dict[str, ast.Call] = {}
    for node in ast.walk(function_tree):
        match node:
            case (
                ast.Assign(targets=[ast.Name(id=name)], value=ast.Call() as value)
                | ast.AnnAssign(target=ast.Name(id=name), value=ast.Call() as value)
                | ast.NamedExpr(target=ast.Name(id=name), value=ast.Call() as value)
            ) if name in once and is_member(value):
                held[name] = value
            case _:
                pass
    return held
