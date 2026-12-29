"""Runs the spec parity checker on the real client sources instead of the projection stubs.

Usage: python tools/check_parity_real.py [spec directory] [--verbose]
With no directory argument, reads `spec/` at the repository root.
The checker of `spec/tools/check_parity.py` reads `*.pyi` files with `ast`; this wrapper copies the `*.py` files of
`clients/python/perennial` to a scratch folder as `*.pyi` and points the checker at it. Exit codes are the checker's own: 0 no difference, 1 differences.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
import tempfile
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / 'perennial'


def _is_overload(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return any(isinstance(d, ast.Name) and d.id == 'overload' for d in function.decorator_list)


def stub_form(source: str) -> str:
    """The source with the implementation of every overloaded method removed, as a stub has it."""
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if not isinstance(node, (ast.ClassDef, ast.Module)):
            continue
        overloaded = {
            member.name
            for member in node.body
            if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)) and _is_overload(member)
        }
        node.body = [
            member
            for member in node.body
            if not (
                isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
                and member.name in overloaded
                and not _is_overload(member)
            )
        ]
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and _is_generated_outcome(node):
            node.body = [_as_property(member) for member in node.body]
    return ast.unparse(tree)


def _is_generated_outcome(node: ast.ClassDef) -> bool:
    """A generated outcome class: a dataclass with slots (the stubs write its fields as properties)."""
    for decorator in node.decorator_list:
        if isinstance(decorator, ast.Call) and ast.unparse(decorator.func) == 'dataclass':
            if any(k.arg == 'slots' for k in decorator.keywords):
                return True
    return False


def _as_property(member: ast.stmt) -> ast.stmt:
    if isinstance(member, ast.AnnAssign) and isinstance(member.target, ast.Name) and not member.target.id.startswith('_'):
        return ast.FunctionDef(
            name=member.target.id,
            args=ast.arguments(
                posonlyargs=[], args=[ast.arg(arg='self')], kwonlyargs=[], kw_defaults=[], defaults=[]
            ),
            body=[ast.Expr(ast.Constant(value=...))],
            decorator_list=[ast.Name(id='property')],
            returns=member.annotation,
            type_params=[],
            lineno=member.lineno,
        )
    return member


def main(argv: list[str]) -> int:
    default_spec = Path(__file__).resolve().parents[3] / 'spec'
    if len(argv) >= 2 and not argv[1].startswith('--'):
        api_dir = Path(argv[1]).resolve()
        checker_args = argv[2:]
    else:
        api_dir = default_spec.resolve()
        checker_args = argv[1:]
    checker_path = api_dir / 'tools' / 'check_parity.py'
    spec = importlib.util.spec_from_file_location('check_parity', checker_path)
    if spec is None or spec.loader is None:
        print(f'cannot load {checker_path}')
        return 2
    sys.path.insert(0, str(checker_path.parent))
    module = importlib.util.module_from_spec(spec)
    sys.modules['check_parity'] = module
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory(prefix='perennial-parity-') as scratch:
        for source in sorted(PACKAGE.glob('*.py')):
            (Path(scratch) / (source.stem + '.pyi')).write_text(stub_form(source.read_text()))
        setattr(module, 'PYTHON_PACKAGE', Path(scratch))
        sys.argv = ['check_parity.py', '--language', 'python', *checker_args]
        return int(module.main())


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
