"""The scan for a made-up fact: a literal that stands in for a value that the core did not give.

A made-up fact is a literal that replaces a missing value: `x or ''`, `d.get(key, 0)`, `getattr(o, name, [])`,
`'' if x is None else x`, a constructor keyword `limit=''`, a nil UUID, the epoch. A fact that the core always gives is
a defect when it is missing; a fact that may be absent has its own variant. Neither is a literal.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from enum import Enum


class SiteKind(Enum):
    OR_LITERAL = 'x or <literal>'
    GET_DEFAULT = '.get(key, <literal>) or getattr(o, name, <literal>)'
    IF_EXPRESSION = '<literal> if x is None else y'
    EMPTY_KEYWORD = 'keyword argument with an empty text'
    NIL_UUID = 'UUID(int=0)'
    EPOCH = 'the epoch as a time'


@dataclass(frozen=True)
class Site:
    kind: SiteKind
    function: str
    text: str
    line: int


def _is_literal(node: ast.expr) -> bool:
    match node:
        case ast.Constant(value=None):
            return False
        case ast.Constant():
            return True
        case ast.UnaryOp(operand=ast.Constant()):
            return True
        case ast.List(elts=[]) | ast.Tuple(elts=[]) | ast.Set(elts=[]):
            return True
        case ast.Dict(keys=[]):
            return True
        case ast.JoinedStr(values=values):
            return not any(isinstance(part, ast.FormattedValue) for part in values)
        case _:
            return False


def _tests_presence(test: ast.expr) -> bool:
    """True when `test` asks whether a value is there: `x is None`, `x is not None`, `x`, `not x`, `isinstance(x, T)`."""
    match test:
        case ast.Compare(ops=[ast.Is() | ast.IsNot()], comparators=[ast.Constant(value=None)]):
            return True
        case ast.Name() | ast.Attribute() | ast.Subscript():
            return True
        case ast.UnaryOp(op=ast.Not(), operand=operand):
            return _tests_presence(operand)
        case ast.Call(func=ast.Name(id='isinstance' | 'len')):
            return True
        case ast.BoolOp(values=values):
            return all(_tests_presence(value) for value in values)
        case _:
            return False


def _site_kind(node: ast.AST) -> SiteKind | None:
    match node:
        case ast.BoolOp(op=ast.Or(), values=[_first, *rest]) if any(_is_literal(v) for v in rest):
            return SiteKind.OR_LITERAL
        case ast.Call(func=ast.Attribute(attr='get'), args=[_, default]) if _is_literal(default):
            return SiteKind.GET_DEFAULT
        case ast.Call(func=ast.Name(id='getattr'), args=[_, _, default]) if _is_literal(default):
            return SiteKind.GET_DEFAULT
        case ast.IfExp(test=test, body=body, orelse=orelse) if _is_literal(body) != _is_literal(orelse) and _tests_presence(test):
            return SiteKind.IF_EXPRESSION
        case ast.Call(func=ast.Name(id='UUID') | ast.Attribute(attr='UUID'), keywords=[ast.keyword(arg='int', value=ast.Constant(value=0))]):
            return SiteKind.NIL_UUID
        case ast.Call(func=ast.Attribute(attr='fromtimestamp'), args=[ast.Constant(value=0), *_]):
            return SiteKind.EPOCH
        case ast.Call(keywords=keywords) if any(kw.arg is not None and isinstance(kw.value, ast.Constant) and kw.value.value == '' for kw in keywords):
            return SiteKind.EMPTY_KEYWORD
        case _:
            return None


class _Collector(ast.NodeVisitor):
    def __init__(self) -> None:
        self.sites: list[Site] = []
        self._scope: list[str] = []

    def _enter(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> None:
        self._scope.append(node.name)
        self.generic_visit(node)
        _ = self._scope.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._enter(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._enter(node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._enter(node)

    def generic_visit(self, node: ast.AST) -> None:
        kind = _site_kind(node)
        if kind is not None:
            self.sites.append(Site(kind, '.'.join(self._scope) or '<module>', ast.unparse(node), getattr(node, 'lineno', 0)))
        super().generic_visit(node)


def made_up_fact_sites(source: str) -> list[Site]:
    """Every made-up-fact site of the Python `source`, in the order of the walk."""
    collector = _Collector()
    collector.visit(ast.parse(source))
    return collector.sites
