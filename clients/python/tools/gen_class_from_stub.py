"""Writes the source of classes of the client from the spec projection stubs and a table of bodies.

The signature, the overloads and the docstring of every member come from the stub, so the client has the surface of
the stub by construction. The behaviour comes from the table of bodies of the class (`BODIES`, a dict keyed by
`(class name, member name)`):

- a member with no overloads: the value is the text of its body (statements, not indented);
- a member with overloads: the value is the text of its implementation, a full `def` or `async def`;
- a member that the table does not name is an error (the tool never writes a stub or a `...` body for a method).

Usage as a module: `render_classes(stub_path, class_names, bodies)` gives the source text.
"""

from __future__ import annotations

import ast
import re
import textwrap
from pathlib import Path


class MissingBody(Exception):
    """A member of the stub has no entry in the table of bodies."""


def _is_overload(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(d, ast.Name) and d.id == 'overload' for d in function.decorator_list)


def _signature_source(function: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """The decorators and the `def` line(s) of a function, without its docstring and body."""
    clone = type(function)(
        name=function.name,
        args=function.args,
        body=[ast.Pass()],
        decorator_list=function.decorator_list,
        returns=function.returns,
        type_params=function.type_params,
        type_comment=None,
        lineno=function.lineno,
    )
    lines = ast.unparse(ast.fix_missing_locations(clone)).split('\n')
    if lines[-1].strip() != 'pass':
        raise MissingBody(f'cannot cut the signature of {function.name}')
    return '\n'.join(lines[:-1])


def _docstring_source(function: ast.FunctionDef | ast.AsyncFunctionDef) -> str | None:
    doc = ast.get_docstring(function, clean=False)
    if doc is None:
        return None
    if '"""' in doc or doc.endswith('"') or '\\' in doc:
        return None
    return '"""' + doc + '"""'


def _ignore_comment(function: ast.FunctionDef | ast.AsyncFunctionDef, stub_lines: list[str]) -> str:
    """The `# pyright: ignore[...]` comment on the `def` lines of the stub, if any."""
    last = function.body[0].lineno - 1 if function.body else function.lineno
    for line in stub_lines[function.lineno - 1 : last]:
        found = re.search(r'#\s*pyright: ignore\[([^\]]*)\]', line)
        if found:
            return '  ' + found.group(0) + ' ' + _ignore_reason(found.group(1))
    return ''


_IGNORE_REASONS: dict[str, str] = {
    'reportOverlappingOverload': (
        'SAFETY: a `Signal[Never]` payload also fits the overload of `Signal[R]` with `R = Never`; the overload '
        'for `Signal[Never]` comes first and gives the outcome without a reply, which is the declared contract'
    ),
}


def _ignore_reason(rules: str) -> str:
    """The SAFETY text for the pyright rules of an ignore comment. A rule without a stated reason stops the generator."""
    reasons: list[str] = []
    for rule in (part.strip() for part in rules.split(',')):
        if rule not in _IGNORE_REASONS:
            raise SystemExit(f'gen_class_from_stub: the stub ignores {rule}, which has no SAFETY reason in _IGNORE_REASONS')
        reasons.append(_IGNORE_REASONS[rule])
    return ' '.join(dict.fromkeys(reasons))


def _render_member(
    class_name: str,
    function: ast.FunctionDef | ast.AsyncFunctionDef,
    is_last_of_name: bool,
    bodies: dict[tuple[str, str], str],
    stub_lines: list[str],
) -> str:
    signature = _signature_source(function)
    ignore = _ignore_comment(function, stub_lines)
    if _is_overload(function):
        out = signature + ' ...' + ignore
        if not is_last_of_name:
            return out
        key = (class_name, function.name)
        if key not in bodies:
            raise MissingBody(f'{class_name}.{function.name} (implementation of the overloads)')
        implementation = textwrap.dedent(bodies[key]).strip('\n')
        return out + '\n\n' + implementation
    key = (class_name, function.name)
    if key not in bodies:
        raise MissingBody(f'{class_name}.{function.name}')
    body = textwrap.dedent(bodies[key]).strip('\n')
    if body.startswith(('def ', 'async def ', '@')):
        return body
    if '= ...' in signature:
        raise MissingBody(f'{class_name}.{function.name} (the stub has a placeholder default `...`: give a full def)')
    doc = _docstring_source(function)
    head = signature + '\n'
    parts = [head]
    if doc is not None:
        parts.append(textwrap.indent(doc, '    ') + '\n')
    parts.append(textwrap.indent(body, '    '))
    return ''.join(parts)


def render_class(
    stub_tree: ast.Module,
    stub_lines: list[str], class_name: str, bodies: dict[tuple[str, str], str], extras: dict[str, str] | None = None
) -> str:
    node = next((n for n in stub_tree.body if isinstance(n, ast.ClassDef) and n.name == class_name), None)
    if node is None:
        raise MissingBody(f'class {class_name} is not in the stub')
    header_lines: list[str] = []
    for decorator in node.decorator_list:
        header_lines.append('@' + ast.unparse(decorator))
    bases = ', '.join(ast.unparse(b) for b in node.bases)
    params = ''
    if node.type_params:
        params = '[' + ', '.join(ast.unparse(p) for p in node.type_params) + ']'
    header_lines.append(f'class {node.name}{params}' + (f'({bases})' if bases else '') + ':')
    out = ['\n'.join(header_lines)]
    doc = ast.get_docstring(node, clean=False)
    if doc is not None and '"""' not in doc and '\\' not in doc and not doc.endswith('"'):
        out.append(f'    """{doc}"""\n')
    if extras is not None and class_name in extras:
        out.append(textwrap.indent(textwrap.dedent(extras[class_name]).strip('\n'), '    '))
    last_of_name: dict[str, int] = {}
    members = list(node.body)
    for index, member in enumerate(members):
        if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
            last_of_name[member.name] = index
    for index, member in enumerate(members):
        if isinstance(member, ast.Expr):
            continue
        if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
            text = _render_member(class_name, member, last_of_name[member.name] == index, bodies, stub_lines)
            out.append(textwrap.indent(text, '    '))
        else:
            out.append(textwrap.indent(ast.unparse(member), '    '))
    return '\n\n'.join(out) + '\n'


def render_classes(
    stub_path: Path, class_names: list[str], bodies: dict[tuple[str, str], str], extras: dict[str, str] | None = None
) -> str:
    source = stub_path.read_text()
    tree = ast.parse(source)
    lines = source.split('\n')
    return '\n\n'.join(render_class(tree, lines, name, bodies, extras) for name in class_names)
