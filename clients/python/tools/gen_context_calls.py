"""Writes horsies/_context_calls.py: the attempt, the output writer and the workflow context, async and blocking.

Usage: python tools/gen_context_calls.py <stub directory> <package directory>
Exit 0: the file is written. Exit 2: a member of a stub has no body in tools/context_bodies.py.

The async classes come from `_context.pyi`, the blocking classes from `_blocking.pyi`, both with the bodies of
`context_bodies.py` (the blocking bodies by one text transform of the async bodies).
"""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import doc_texts  # noqa: E402
import context_bodies  # noqa: E402
import gen_class_from_stub as gen  # noqa: E402

ASYNC_TO_BLOCKING_NAMES = {
    'AsyncOutputWriter': 'OutputWriter',
    'AsyncAttempt': 'Attempt',
    'AsyncWorkflowContext': 'WorkflowContext',
    'AsyncNoWaitApp': 'NoWaitApp',
}


_SHIELDED_WRITE = context_bodies.BODIES[('AsyncOutputWriter', 'write')]
"""The body of the async `output.write`. A blocking write has no caller that asyncio cancels, so it needs no shield."""


def to_blocking(text: str) -> str:
    """The blocking form of async source: one transform, never edited by hand."""
    text = text.replace('await self._eng._call_async(', 'self._eng._call_blocking(')
    text = text.replace('await self._core.run_wire_async(', 'self._core.run_wire_blocking(')
    text = text.replace('await self._wait_all(', 'self._wait_all(')
    text = text.replace('await self.new_id()', 'self.new_id()')
    text = text.replace(_SHIELDED_WRITE, 'self._write_in_turn(chunk)\n')
    text = text.replace('async with self._turn:', 'with self._turn:').replace('asyncio.Lock', 'threading.Lock')
    text = text.replace('async def ', 'def ')
    text = text.replace('_app_mod.AsyncNoWaitApp', '_blocking_mod.NoWaitApp')
    text = text.replace('from horsies._app import', 'from horsies._blocking import')
    for old, new in ASYNC_TO_BLOCKING_NAMES.items():
        text = re.sub(rf'\b{old}\b', new, text)
    return text


def blocking_tables() -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    bodies: dict[tuple[str, str], str] = {}
    for (async_class, member), text in context_bodies.BODIES.items():
        bodies[(ASYNC_TO_BLOCKING_NAMES[async_class], member)] = to_blocking(text)
    extras = {ASYNC_TO_BLOCKING_NAMES[name]: to_blocking(text) for name, text in context_bodies.EXTRAS.items()}
    return bodies, extras


def _stub_import_modules(tree: ast.Module, own_module: str) -> dict[str, str]:
    """Name -> module of the package that gives it (`horsies._outcomes`), for the names of a stub."""
    names: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.level == 1 and node.module is not None:
            for alias in node.names:
                names[alias.asname or alias.name] = f'horsies.{node.module}'
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            for alias in node.names:
                names[alias.asname or alias.name] = node.module
        elif isinstance(node, (ast.ClassDef, ast.FunctionDef)):
            names.setdefault(node.name, own_module)
    return names


def _used_names(tree: ast.Module, class_names: list[str]) -> set[str]:
    used: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name in class_names:
            for inner in ast.walk(node):
                if isinstance(inner, ast.Name):
                    used.add(inner.id)
    return used


def _generated_imports(
    async_tree: ast.Module, blocking_tree: ast.Module, own_async: str, own_blocking: str
) -> str:
    by_module: dict[str, set[str]] = {}
    for tree, own, classes in (
        (async_tree, own_async, context_bodies.ASYNC_CLASSES),
        (blocking_tree, own_blocking, context_bodies.BLOCKING_CLASSES),
    ):
        table = _stub_import_modules(tree, own)
        for name in _used_names(tree, classes):
            module = table.get(name)
            if module is None or module.startswith(('typing', 'collections', 'datetime', 'uuid', 'enum', 'types')):
                continue
            if name in classes:
                continue
            by_module.setdefault(module, set()).add(name)
    lines = ['# --- Names of the stub signatures: the type checker needs them, the code does not', 'if TYPE_CHECKING:']
    for module in sorted(by_module):
        names = sorted(by_module[module] - context_bodies.RUNTIME_NAMES)
        if not names:
            continue
        lines.append(f'    from {module} import (')
        lines.extend(f'        {name},' for name in names)
        lines.append('    )')
    return '\n'.join(lines)


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    stubs, package = Path(argv[1]), Path(argv[2])
    async_source = (stubs / '_context.pyi').read_text()
    blocking_source = (stubs / '_blocking.pyi').read_text()
    async_tree, blocking_tree = ast.parse(async_source), ast.parse(blocking_source)
    try:
        async_text = gen.render_classes(
            stubs / '_context.pyi', context_bodies.ASYNC_CLASSES, context_bodies.BODIES, context_bodies.EXTRAS
        )
    except gen.MissingBody as missing:
        print(f'gen_context_calls: no body for {missing}', file=sys.stderr)
        return 2
    blocking_bodies, blocking_extras = blocking_tables()
    try:
        blocking_text = gen.render_classes(
            stubs / '_blocking.pyi', context_bodies.BLOCKING_CLASSES, blocking_bodies, blocking_extras
        )
    except gen.MissingBody as missing:
        print(f'gen_context_calls: no blocking body for {missing}', file=sys.stderr)
        return 2
    imports = _generated_imports(async_tree, blocking_tree, 'horsies._context', 'horsies._blocking')
    (package / '_context_calls.py').write_text(
        context_bodies.PRELUDE
        + '\n'
        + imports
        + '\n\n\n'
        + context_bodies.POSTLUDE
        + '\n\n\n'
        + async_text
        + '\n\n'
        + blocking_text
        + '\n\nimport horsies._app as _app_mod  # noqa: E402\n'
        + 'import horsies._blocking as _blocking_mod  # noqa: E402\n'
        + 'import horsies._context as _ctx_mod  # noqa: E402\n'
    )
    doc_texts.apply_texts(package / '_context_calls.py', stubs)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
