"""Writes perennial/__init__.py: every public name of the spec stubs, imported from the module of the same name; and
perennial/sets.py: the exact sets of the calls, which the root does not export.

Usage: python tools/gen_init.py [--check] <stub directory> <package directory>
`--check` compares the two files with the generated text and writes nothing.
Exit 0: the files are written, or with --check they are current. Exit 1: with --check, a file differs from the generated
text (listed). Exit 2: a usage error, or a public name of a stub is missing in its module of the package (listed).
"""

from __future__ import annotations

import ast
import sys
import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parent.parent / 'pyproject.toml'

MODULES = (
    '_app', '_blocking', '_codes', '_context', '_definitions', '_outcomes', '_transaction_outcomes', '_reasons', '_runs',
    '_testing',
)


def exported_names(stub: Path) -> list[tuple[str, list[str]]]:
    """The names that the stub `__init__.pyi` or `sets.pyi` takes from each module of the package."""
    found: list[tuple[str, list[str]]] = []
    for node in ast.parse(stub.read_text(encoding='utf-8')).body:
        match node:
            case ast.ImportFrom(module=str(module), names=aliases):
                found.append((module, [alias.asname or alias.name for alias in aliases]))
            case _:
                pass
    return found


def public_names_of(tree: ast.Module, *, own_only: bool) -> list[str]:
    """Public top-level names: classes, functions, aliases and constants. With `own_only`, imports do not count."""
    names: list[str] = []
    for node in tree.body:
        match node:
            case ast.ClassDef(name=name) | ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name):
                names.append(name)
            case ast.TypeAlias(name=ast.Name(id=name)):
                names.append(name)
            case ast.Assign(targets=[ast.Name(id=name)]):
                names.append(name)
            case ast.AnnAssign(target=ast.Name(id=name)):
                names.append(name)
            case ast.ImportFrom(names=aliases) if not own_only:
                names.extend(alias.asname or alias.name for alias in aliases)
            case _:
                pass
    return sorted({n for n in names if not n.startswith('_')})


def sets_module_text(stubs: Path) -> str:
    """The source of `perennial/sets.py`: the names of the stub `sets.pyi`."""
    names = exported_names(stubs / 'sets.pyi')
    lines = [
        '"""The exact sets of the calls: the outcomes of each call (`SendOutcome`), its reasons, the answers of held calls',
        '(`HeldSendAnswer`) and the codes of each reason (`SendDeploy`). A program names one of them to type a value that it',
        'passes on. The classes that it matches (`Sent`, `NotSent`) are in `perennial`.',
        '',
        'Written by tools/gen_init.py from the spec stub of the same name. Do not edit.',
        '"""',
        '',
        'from __future__ import annotations',
        '',
    ]
    for module, module_names in names:
        lines += [f'from perennial.{module} import (', *(f'    {n} as {n},' for n in module_names), ')']
    lines += ['', '__all__ = [', *(f"    '{n}'," for n in sorted(n for _, ns in names for n in ns)), ']', '']
    return '\n'.join(lines)


def package_version() -> str:
    """The version of `pyproject.toml`: the one source of the Python package version."""
    return tomllib.loads(PYPROJECT.read_text(encoding='utf-8'))['project']['version']


def init_module_text(stubs: Path, package: Path) -> tuple[str, list[str]]:
    """The text of `__init__.py`, and each public name of a stub that its module of the package lacks. Reads files."""
    version = package_version()
    lines = [
        f'"""Perennial Python client public API ({version}).',
        '',
        'Importing `perennial` starts no runtime, no thread, and no database connection.',
        'Written by tools/gen_init.py from the public names of the spec stubs. Do not edit.',
        '"""',
        '',
        'from __future__ import annotations',
        '',
        'import perennial._core as _core',
        'import perennial._build_check',
        'import perennial._build_text',
        '',
        'perennial._build_check.refuse_another_build(_core, perennial._build_text.BUILD_TEXT)',
        '',
        'import perennial._outcomes',
    ]
    missing: list[str] = []
    all_names: list[str] = []
    in_root = dict(exported_names(stubs / '__init__.pyi'))
    for module in MODULES:
        wanted = in_root.get(module, [])
        real = set(public_names_of(ast.parse((package / f'{module}.py').read_text()), own_only=False))
        absent = [n for n in wanted if n not in real]
        missing.extend(f'{module}.{n}' for n in absent)
        present = [n for n in wanted if n in real]
        all_names.extend(present)
        if not present:
            continue
        lines.append(f'from perennial.{module} import (')
        lines.extend(f'    {n} as {n},' for n in present)
        lines.append(')')
    lines += [
        '',
        'perennial._outcomes.bind_runtime_names()',
        '',
        'import perennial.sets as sets',
        '',
        f"__version__ = '{version}'",
        '',
        '_core.set_defect_class(PerennialDefect)',
        '',
        '__all__ = [',
        "    '__version__',",
        *[f"    '{n}'," for n in sorted({*all_names, 'sets'})],
        ']',
        '',
    ]
    return '\n'.join(lines), missing


def main(argv: list[str]) -> int:
    arguments = argv[1:]
    check = arguments[:1] == ['--check']
    if check:
        arguments = arguments[1:]
    if len(arguments) != 2:
        print(__doc__)
        return 2
    stubs, package = Path(arguments[0]), Path(arguments[1])
    init_text, missing = init_module_text(stubs, package)
    files = {package / '__init__.py': init_text, package / 'sets.py': sets_module_text(stubs)}
    stale: list[Path] = []
    if check:
        stale = [path for path, text in files.items() if not path.is_file() or path.read_text() != text]
        for path in stale:
            print(f'{path} differs from the generated text: run python3 clients/python/tools/gen_init.py '
                  'spec/python/perennial clients/python/perennial', file=sys.stderr)
    else:
        for path, text in files.items():
            path.write_text(text)
    if missing:
        print('missing in the package:', *missing, sep='\n  ', file=sys.stderr)
        return 2
    return 1 if stale else 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
