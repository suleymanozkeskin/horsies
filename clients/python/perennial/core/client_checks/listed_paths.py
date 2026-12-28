"""The Python paths that a rule of the body scan refuses, read from the rule table (`_catalog/check_rules.py`).

An entry of the table names an object, and a body may write that object in another way: `from os import listdir`,
`io.open`. So an entry matches by its listed path and by the own name of its object (`names.own_name`).
"""

from __future__ import annotations

import dataclasses
import functools
import pkgutil

from perennial._catalog.catalog import CheckProblemCode
from perennial._catalog.check_rules import rule_of
from perennial._reasons import PerennialDefect
from perennial.core.client_checks.names import own_name


@dataclasses.dataclass(frozen=True, slots=True)
class ListedPaths:
    """The list of one rule: the names of its single paths, and the prefixes of the packages that it lists whole."""

    names: frozenset[str]
    prefixes: tuple[str, ...]

    def first_of(self, names: tuple[str, ...]) -> str | None:
        """The first of the `names` of one written path that is on the list, or `None`."""
        return next((name for name in names if name in self.names or name.startswith(self.prefixes)), None)


@functools.cache
def listed_paths(code: CheckProblemCode) -> ListedPaths:
    """The Python paths on the list of `code`. An entry `package.*` lists every path below the package, also those of its
    C module (`_package`). A single path names an object of the standard library, so its names never change."""
    floors = rule_of(code).floors
    if isinstance(floors, str) or isinstance(floors.python, str):
        raise PerennialDefect('check rules', f'the rule {code.value} lists no Python paths')
    names: set[str] = set()
    prefixes: list[str] = []
    for entry in floors.python:
        package = entry.text.removesuffix('.*')
        if entry.kind == 'FORM' or entry.text.endswith(')'):
            continue  # a form of syntax: the scan has its own check for it
        if package != entry.text:
            prefixes.extend((f'{package}.', f'_{package}.'))
            continue
        own = own_name(pkgutil.resolve_name(entry.text if '.' in entry.text else f'builtins.{entry.text}'))
        names.update((entry.text,) if own is None else (entry.text, own))
    return ListedPaths(names=frozenset(names), prefixes=tuple(prefixes))
