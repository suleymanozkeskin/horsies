"""Names in a body, resolved by identity.

The head name of a path (`t` in `t.time()`) resolves through the closure, the globals and the builtins of the body to an
object. The path then becomes the qualified name of that object (`time.time`), so an alias or a `from` import does not
hide a call. A name that the body binds itself (a parameter, an assignment, an import inside the body) is local and
never matches. A head that does not resolve to a module, a class or a function keeps its text.

Nothing here runs code of the app. A body reads the objects of the app when it runs. At the time of the check an object
can be not ready (settings that are not loaded), and a read of it can have effects.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import builtins
import dataclasses
import dis
import inspect
import os
import types
import weakref
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from typing import Final, TypeIs, cast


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


def _bindings_in(function_tree: ast.AST) -> Iterator[str]:
    """Each place where the body binds a name itself: parameters, stored names, imports, definitions, the captures of a
    `match` and `except ... as` names. The own name of the function is none of them: its definition binds it outside the
    body."""
    for node in ast.walk(function_tree):
        match node:
            case ast.arg(arg=name) | ast.Name(id=name, ctx=ast.Store() | ast.Del()):
                yield name
            case ast.Import(names=aliases) | ast.ImportFrom(names=aliases):
                yield from ((alias.asname or alias.name).split('.')[0] for alias in aliases)
            case ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name) | ast.ClassDef(name=name):
                if node is not function_tree:
                    yield name
            case ast.MatchAs(name=str() as name) | ast.MatchStar(name=str() as name) | ast.MatchMapping(rest=str() as name):
                yield name
            case ast.ExceptHandler(name=str() as name):
                yield name
            case _:
                pass


def names_bound_in(function_tree: ast.AST) -> frozenset[str]:
    """The names that the body binds itself."""
    return frozenset(_bindings_in(function_tree))


def names_bound_once(function_tree: ast.AST) -> frozenset[str]:
    """The names that the body binds in one place: such a name has one meaning in the body."""
    return frozenset(name for name, places in Counter(_bindings_in(function_tree)).items() if places == 1)


_GLOBAL_NAMES_BY_CODE: Final[weakref.WeakKeyDictionary[types.CodeType, frozenset[str]]] = weakref.WeakKeyDictionary()
"""The answers of `_global_names_of`. An entry goes with its code object."""


def _global_names_of(code: types.CodeType) -> frozenset[str]:
    """The names that `code` itself loads as a global or a builtin; those of a nested body are not among them. It reads the
    bytecode of a code object once: the bytecode never changes."""
    known = _GLOBAL_NAMES_BY_CODE.get(code)
    if known is None:
        known = frozenset(step.argval for step in dis.get_instructions(code) if step.opname == 'LOAD_GLOBAL')
        _GLOBAL_NAMES_BY_CODE[code] = known
    return known


# SAFETY: `__wrapped__` is what a decorator of the app sets, of any kind; the callers check the type of the answer.
def _written_function(fn: Callable[..., object]) -> object:
    """The function whose source `inspect.getsource` gives for `fn`: under a decorator with `functools.wraps`, the
    decorated one. Its names mean what its own module and closure hold, and not those of the decorator."""
    current: object = fn
    seen: set[int] = set()
    while id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, types.MethodType):
            current = current.__func__
        elif isinstance(current, types.FunctionType):
            current = getattr(current, '__wrapped__', current)
    return current


def resolve_name(name: str, fn: Callable[..., object]) -> object:
    """The object that `name` means in the source of `fn`: a closure name, a global or a builtin. `None` when there is
    none.

    The rule is the one of `inspect.getclosurevars`, which reads the whole bytecode of `fn` at each call. Only a builtin
    needs the bytecode here: it counts when the code of `fn` itself loads the name.
    """
    function = _written_function(fn)
    if not isinstance(function, types.FunctionType):
        # A callable with no Python code (a builtin, an extension function, an object with `__call__`).
        globs = getattr(fn, '__globals__', None)
        # SAFETY: `__globals__` of a callable is the dict of its module, and the keys of a module dict are `str`.
        return cast('Mapping[str, object]', globs).get(name) if isinstance(globs, Mapping) else None
    module_names = function.__globals__
    try:
        held = {var: cell.cell_contents for var, cell in zip(function.__code__.co_freevars, function.__closure__ or ())}
    # kein-slop: ignore[no-swallowed-failure] -- a cell with no value yet (the body refers to a later definition): the name resolves through the globals only
    except ValueError:
        return module_names.get(name)
    if name in held:
        return held[name]
    if name in module_names:
        return module_names[name]
    builtin_names = module_names.get('__builtins__', builtins.__dict__)
    if isinstance(builtin_names, types.ModuleType):
        builtin_names = builtin_names.__dict__
    if name not in builtin_names or name not in _global_names_of(function.__code__):
        return None
    return builtin_names[name]


def is_of_type[Kind](value: object, kind: type[Kind]) -> TypeIs[Kind]:
    """Whether the type of `value` is `kind` or a subclass of it.

    `isinstance` also asks `value` for its `__class__`, and a lazy object of the app loads itself to answer.
    """
    return issubclass(type(value), kind)


# SAFETY: the owner is an object of the app, of any kind; `getattr_static` reads it, and the checks below pick a module, a class or a slot.
def _held_member(owner: object, name: str) -> object | None:
    """What the module, the class or the object `owner` holds under `name`, or `None`.

    It runs no property, no other descriptor and no `__getattr__`. A name that needs one of them to get its value is not
    held. A method of an object is not held either: the class holds it.
    """
    member: object = inspect.getattr_static(owner, name, None)
    if is_of_type(member, staticmethod):
        return member.__func__
    if is_of_type(owner, types.ModuleType) or is_of_type(owner, type):
        return member
    if is_of_type(member, types.MemberDescriptorType):
        try:
            return member.__get__(owner)
        # kein-slop: ignore[no-swallowed-failure] -- Python reports an empty slot with this error: `None` is the named state "holds nothing"
        except AttributeError:
            return None
    held_by_the_class = member is inspect.getattr_static(type(owner), name, None)
    is_descriptor = inspect.getattr_static(type(member), '__get__', None) is not None
    return None if held_by_the_class and is_descriptor else member


def resolve_dotted_name(dotted: str | None, fn: Callable[..., object]) -> object | None:
    """The object that a path means in `fn`, or `None` when no module, class or object on the path holds the next name."""
    if not dotted:
        return None
    parts = dotted.split('.')
    obj = resolve_name(parts[0], fn)
    for part in parts[1:]:
        if obj is None:
            return None
        obj = _held_member(obj, part)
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


def _has_qualified_names(kind: type) -> bool:
    """Whether the objects of `kind` have a qualified name: classes, methods and each kind of function, also those that
    an extension module makes. An object of the app that only acts as a function has none."""
    is_class_or_method = issubclass(kind, (type, types.MethodType, classmethod, staticmethod))
    return is_class_or_method or any('__qualname__' in vars(entry) for entry in kind.__mro__)


# SAFETY: the value is what a name resolved to, of any kind; the checks below pick a module, a class, a routine or the environment and give `None` for the rest.
def own_name(value: object) -> str | None:
    """The qualified name that an object has itself, or `None` for an object with no name.

    It can differ from the path that a program writes: `os.listdir` is `posix.listdir`. A method of a C class names no
    module, so its class gives one: `random.random` is `random.Random.random`. The environment of the process is an
    object with no name; it goes by the one path that it has.
    """
    if is_of_type(value, types.ModuleType):
        name = _held_member(value, '__name__')
        return name if isinstance(name, str) else None
    if value is os.environ:
        return 'os.environ'
    if os.supports_bytes_environ and value is os.environb:
        return 'os.environb'
    if not _has_qualified_names(type(value)):
        return None
    module = getattr(value, '__module__', None)
    qualname = getattr(value, '__qualname__', None)
    if module is None and is_of_type(value, types.ClassMethodDescriptorType):
        return _name_in_class(value.__name__, value.__objclass__)
    if module is None and is_of_type(value, types.BuiltinMethodType):
        return _name_in_class(value.__name__, value.__self__ if is_of_type(value.__self__, type) else type(value.__self__))
    if not isinstance(module, str) or not isinstance(qualname, str):
        return None
    return qualname if module == 'builtins' else f'{module}.{qualname}'


def _name_in_class(name: str, owner: type) -> str:
    return f'{owner.__module__}.{owner.__qualname__}.{name}'


def canonical_path(dotted: str, function: Callable[..., object], local_names: frozenset[str]) -> CanonicalPath:
    """The path that a written `dotted` path means in `function`. `local_names` are the names that the body binds."""
    head, _, rest = dotted.partition('.')
    if head in local_names:
        return LocalPath()
    qualified_head = own_name(resolve_name(head, function))
    if qualified_head is None:
        return UnresolvedPath(dotted)
    return ResolvedPath(f'{qualified_head}.{rest}' if rest else qualified_head)


def names_of_path(dotted: str, function: Callable[..., object], local_names: frozenset[str]) -> tuple[str, ...]:
    """The names of a written path for the floor lists: the path from its resolved head, and the own name of the object
    at its end (`io.open` is `_io.open`). None for a path whose head the body binds."""
    match canonical_path(dotted, function, local_names):
        case LocalPath():
            return ()
        case UnresolvedPath(text=text):
            return (text,)
        case ResolvedPath(text=text):
            own = own_name(resolve_dotted_name(dotted, function))
            return (text,) if own is None else (text, own)
