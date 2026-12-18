"""Names in a body, resolved by identity.

The head name of a path (`t` in `t.time()`) resolves through the closure, the globals and the builtins of the body to an
object. The path then becomes the qualified name of that object (`time.time`), so an alias or a `from` import does not
hide a call. A name that the body binds itself (a parameter, an assignment, an import inside the body) is local and
never matches. A head that does not resolve to a module, a class or a function keeps its text.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
import types
from collections.abc import Callable, Mapping
from typing import cast


def dotted_name(node: ast.AST) -> str | None:
    """The text of a path of names and attributes (`a.b.c`), or `None` for any other form. Iterative."""
    parts: list[str] = []
    current: ast.AST = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if not isinstance(current, ast.Name):
        return None
    parts.append(current.id)
    return '.'.join(reversed(parts))


def names_bound_in(function_tree: ast.AST) -> frozenset[str]:
    """The names that the body binds itself: parameters, stored names, imports, definitions, `except ... as` names."""
    bound: set[str] = set()
    for node in ast.walk(function_tree):
        match node:
            case ast.arg(arg=name):
                bound.add(name)
            case ast.Name(id=name, ctx=ast.Store() | ast.Del()):
                bound.add(name)
            case ast.Import(names=aliases) | ast.ImportFrom(names=aliases):
                bound.update((alias.asname or alias.name).split('.')[0] for alias in aliases)
            case ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name) | ast.ClassDef(name=name):
                bound.add(name)
            case ast.ExceptHandler(name=str() as name):
                bound.add(name)
            case _:
                pass
    return frozenset(bound)


def resolve_name(name: str, fn: Callable[..., object]) -> object:
    """The object that `name` means in `fn`: a closure name, a global or a builtin. `None` when there is none."""
    try:
        closure = inspect.getclosurevars(fn)
        if name in closure.nonlocals:
            return closure.nonlocals[name]
        if name in closure.globals:
            return closure.globals[name]
        if name in closure.builtins:
            return closure.builtins[name]
    # kein-slop: ignore[no-swallowed-failure] -- a callable whose closure cannot be read (a builtin, an extension function) is resolved through its globals below
    except (TypeError, ValueError):
        pass
    globs = getattr(fn, '__globals__', None)
    if isinstance(globs, Mapping):
        # SAFETY: `__globals__` of a function is the dict of its module, and the keys of a module dict are `str`.
        return cast('Mapping[str, object]', globs).get(name)
    return None


def resolve_dotted_name(dotted: str | None, fn: Callable[..., object]) -> object | None:
    """The object that a path means in `fn`, or `None`."""
    if not dotted:
        return None
    parts = dotted.split('.')
    obj = resolve_name(parts[0], fn)
    for part in parts[1:]:
        if obj is None:
            return None
        # kein-slop: ignore[no-dynamic-getattr] -- the path comes from the source of the checked function: each part names an attribute to follow
        obj = getattr(obj, part, None)
    return obj


@dataclasses.dataclass(frozen=True, slots=True)
class LocalPath:
    """The head of the path is a name that the body binds itself: it never matches a listed path."""


@dataclasses.dataclass(frozen=True, slots=True)
class ResolvedPath:
    """The head of the path resolved to a module, a class or a function; `text` is the qualified path."""

    text: str


@dataclasses.dataclass(frozen=True, slots=True)
class UnresolvedPath:
    """The head of the path did not resolve to a module, a class or a function; `text` is the written path."""

    text: str


type CanonicalPath = LocalPath | ResolvedPath | UnresolvedPath


# SAFETY: the value is what a name resolved to, of any kind; the isinstance checks below pick a module, a class or a routine and give `None` for the rest.
def _qualified_head(head_object: object) -> str | None:
    if isinstance(head_object, types.ModuleType):
        return head_object.__name__
    if isinstance(head_object, type) or inspect.isroutine(head_object):
        module = getattr(head_object, '__module__', None)
        qualname = getattr(head_object, '__qualname__', None)
        if not isinstance(module, str) or not isinstance(qualname, str):
            return None
        return qualname if module == 'builtins' else f'{module}.{qualname}'
    return None


def canonical_path(dotted: str, function: Callable[..., object], local_names: frozenset[str]) -> CanonicalPath:
    """The path that a written `dotted` path means in `function`. `local_names` are the names that the body binds."""
    head, _, rest = dotted.partition('.')
    if head in local_names:
        return LocalPath()
    qualified_head = _qualified_head(resolve_name(head, function))
    if qualified_head is None:
        return UnresolvedPath(dotted)
    return ResolvedPath(f'{qualified_head}.{rest}' if rest else qualified_head)


def matching_text(path: CanonicalPath) -> str | None:
    """The text to match against the floor lists, or `None` for a local name."""
    match path:
        case LocalPath():
            return None
        case ResolvedPath(text=text) | UnresolvedPath(text=text):
            return text
