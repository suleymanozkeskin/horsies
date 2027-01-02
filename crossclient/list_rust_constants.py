"""List the numeric constants of the Rust code (the core, the bridges, the Rust client) that are not in the registry.

Run from the repository root: `python3 crossclient/list_rust_constants.py > crossclient/bounds_core_inventory.tsv`.

A row is one `const` or `static` item of non-test code whose initializer holds a number. An item behind `cfg(test)`, or behind the
gate that also opens it to the tests of another crate (`cfg(any(test, feature = "test-support"))`), is left out, and nothing else of
its file: a gated `mod name;` leaves out the file of the module and the files below it. The column `registered` is
`yes` when `crossclient/bounds.toml` lists the constant as a use of a bound. This is a listing: it does not fail. The
Rust check that fails on an unregistered bound is a later package.

Columns: file, name, type, initializer, registered. The rows are sorted, and a row holds no line number: an edit that only
moves a constant leaves the listing as it is.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT / 'scripts'))

from rust_gates import gated_places, without_places  # noqa: E402  # the folder of the module is no package

# The source folders besides those of the core, which core/tests/fixtures/crates.toml names.
OTHER_ROOTS = ('clients/rust/perennial/src', 'clients/rust/macros/src', 'clients/python/bridge/src', 'clients/typescript/bridge/src')
CONSTANT = re.compile(r'^\s*(?:pub(?:\([a-z]+\))?\s+)?(?:const|static)\s+([A-Z][A-Z0-9_]*)\s*:\s*([^=]+?)\s*=\s*(.+?);?\s*$')
# `scripts/gen_build_text.py` writes it: a digest is no bound, and it changes with each change of a bridge.
BUILD_TEXT_FILE = 'build_text.rs'
HAS_NUMBER =re.compile(r'(?<![A-Za-z_])\d')


def is_test_file(path: Path) -> bool:
    parts = path.relative_to(REPOSITORY_ROOT).parts
    return any(part == 'tests' or part.endswith('_tests') for part in parts) or path.name.endswith('_tests.rs') or path.name in {'tests.rs', 'test_support.rs'}


def files_of_a_module(parent: Path, module: str) -> tuple[Path, ...]:
    """The file and the folder that `mod <module>;` of the file `parent` can name; `module` is a name or a `path` text."""
    if module.endswith('.rs'):
        return (parent.parent / module,)
    folder = parent.parent if parent.stem in {'lib', 'main', 'mod'} else parent.with_suffix('')
    return (folder / f'{module}.rs', folder / module)


def roots() -> tuple[str, ...]:
    crates = tomllib.loads((REPOSITORY_ROOT / 'core/tests/fixtures/crates.toml').read_text(encoding='utf-8'))['crate']
    return (*(f'{crate["folder"]}/src' for crate in crates), *OTHER_ROOTS)


def registered_uses() -> set[tuple[str, str]]:
    registry = tomllib.loads((REPOSITORY_ROOT / 'crossclient' / 'bounds.toml').read_text(encoding='utf-8'))
    return {(use['file'], use['name']) for entry in registry['bound'] for use in entry['uses']}


def main() -> int:
    registered = registered_uses()
    rows: list[tuple[str, str, str, str, str]] = []
    for root in roots():
        texts: dict[Path, str] = {}
        of_tests: set[Path] = set()
        for path in sorted((REPOSITORY_ROOT / root).rglob('*.rs')):
            if is_test_file(path) or path.name == BUILD_TEXT_FILE:
                continue
            source = path.read_text(encoding='utf-8')
            gated = gated_places(source)
            texts[path] = without_places(source, gated)
            for place in gated:
                if place.module_file is not None:
                    of_tests.update(files_of_a_module(path, place.module_file))
        for path, text in texts.items():
            if path in of_tests or not of_tests.isdisjoint(path.parents):
                continue
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            for line in text.splitlines():
                match = CONSTANT.match(line)
                if match is None or not HAS_NUMBER.search(match.group(3)):
                    continue
                name, kind, initializer = match.group(1), match.group(2), match.group(3)
                rows.append((relative, name, kind, initializer, 'yes' if (relative, name) in registered else 'no'))
    sys.stdout.write('file\tname\ttype\tinitializer\tregistered\n')
    for row in sorted(rows):
        sys.stdout.write('\t'.join(row) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
