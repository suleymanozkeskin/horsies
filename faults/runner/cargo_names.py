"""Check in the Rust source text that a cargo entry names a test, with no cargo call.

The check follows the crate, the target, each module of the test path and the test function. It does not evaluate
`cfg`, expand macros or compile. A name that passes here and is no test of the build is caught when the entry runs:
`faults/runner/execute.py` reports `SETUP_FAILED` for an entry with which cargo runs 0 tests or does not compile.
"""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from typing import Any, Final

from faults.runner.model import Err, ManifestEntry, Ok, Outcome

# The macros that write the scenario tests of clients/rust/tests/e2e, one test for each `Mode => name` of the call.
# clients/rust/tests/e2e/src/lib.rs defines them.
TEST_MACROS: Final = ('scenario_per_mode', 'scenario_per_mode_ignored')

_ATTRIBUTES: Final = r'(?P<attributes>(?:#\[[^\]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?'
_TEST_ATTRIBUTE_RE: Final = re.compile(r'#\[(?:test\]|tokio::test\b)')
_PATH_ATTRIBUTE_RE: Final = re.compile(r'#\[path\s*=\s*"([^"]*)"\]')
_COMMENT_OR_LITERAL_RE: Final = re.compile(
    r"""//[^\n]*|/\*.*?\*/|\br(?P<hashes>\#*)".*?"(?P=hashes)|"(?:[^"\\]|\\.)*"|'(?:[^'\\\n]|\\[^u]|\\u\{\w+\})'""",
    re.DOTALL,
)


class RefusalCause(str, Enum):
    CRATE_MISSING = 'crate missing'
    FEATURE_MISSING = 'feature missing'
    TARGET_MISSING = 'target missing'
    TARGET_WITHOUT_HARNESS = 'target with harness = false'
    MODULE_MISSING = 'module missing'
    MODULE_FILE_MISSING = 'module file missing'
    FUNCTION_MISSING = 'function missing'
    NOT_A_TEST = 'function without a test attribute'


@dataclass(frozen=True, slots=True)
class Refusal:
    cause: RefusalCause
    file: Path
    detail: str


@dataclass(frozen=True, slots=True)
class _Module:
    """The text of one module. `code` is `source` with each comment and literal blanked, at the same positions.
    `child_folder` holds the file of `mod name;`, and `path_folder` is the base of `#[path]`."""

    file: Path
    source: str
    code: str
    child_folder: Path
    path_folder: Path


def parse_cargo_entry_id(entry_id: str) -> tuple[str, str]:
    """Parse ``"<crate> --exact <test_path>"`` into ``(crate, test_path)``. Pure."""
    parts = entry_id.split()
    if len(parts) != 3 or parts[1] != '--exact':
        raise ValueError(f'invalid cargo entry id: {entry_id!r}')
    return parts[0], parts[2]


def _blank(text: str) -> str:
    return re.sub(r'[^\n]', ' ', text)


def _top_level(code: str) -> str:
    """`code` with the text inside each pair of braces blanked. Pure."""
    parts: list[str] = []
    depth = 0
    for part in re.split(r'([{}])', code):
        depth -= part == '}'
        parts.append(part if depth == 0 else _blank(part))
        depth += part == '{'
    return ''.join(parts)


def _open_file(file: Path, child_folder: Path) -> _Module:
    source = file.read_text(encoding='utf-8')
    code = _COMMENT_OR_LITERAL_RE.sub(lambda match: _blank(match.group()), source)
    return _Module(file, source, code, child_folder, file.parent)


def _package_files(repo_root: Path, manifest: str | None) -> list[Path]:
    if manifest is not None:
        return [repo_root / manifest]
    workspace = tomllib.loads((repo_root / 'Cargo.toml').read_text(encoding='utf-8'))['workspace']
    return [repo_root / member / 'Cargo.toml' for member in workspace['members']]


def _target_root(repo_root: Path, crate: str, entry: ManifestEntry) -> Outcome[Path, Refusal]:
    """The root file of the target of `entry`, after the checks of the crate and the features."""
    for cargo_toml in _package_files(repo_root, entry.cargo_manifest):
        if cargo_toml.is_file():
            package = tomllib.loads(cargo_toml.read_text(encoding='utf-8'))
            if package['package']['name'] == crate:
                return _root_in_package(cargo_toml, package, entry)
    where = repo_root / (entry.cargo_manifest or 'Cargo.toml')
    return Err(Refusal(RefusalCause.CRATE_MISSING, where, f'no package has the name {crate!r}'))


def _root_in_package(cargo_toml: Path, package: dict[str, Any], entry: ManifestEntry) -> Outcome[Path, Refusal]:
    absent = [feature for feature in entry.cargo_features if feature not in package.get('features', {})]
    if absent:
        return Err(Refusal(RefusalCause.FEATURE_MISSING, cargo_toml, f'[features] does not have {absent}'))
    name = entry.cargo_target
    default_path = 'src/lib.rs' if name == 'lib' else f'tests/{name}.rs'
    tables: list[dict[str, Any]] = [package.get('lib', {})] if name == 'lib' else package.get('test', [])
    no_table: dict[str, Any] = {}
    target = next((table for table in tables if name == 'lib' or table['name'] == name), no_table)
    if target.get('harness') is False:
        return Err(Refusal(RefusalCause.TARGET_WITHOUT_HARNESS, cargo_toml, f'{name!r} has its own main'))
    root = cargo_toml.parent / target.get('path', default_path)
    if not root.is_file():
        return Err(Refusal(RefusalCause.TARGET_MISSING, cargo_toml, f'the target {name!r} has no file {root}'))
    return Ok(root)


def _child_module(parent: _Module, name: str) -> Outcome[_Module, Refusal]:
    """The module `name` that `parent` declares, inline or in its own file."""
    declared = re.search(rf'{_ATTRIBUTES}\bmod\s+{name}\s*(?P<end>[;{{])', _top_level(parent.code))
    if declared is None:
        return Err(Refusal(RefusalCause.MODULE_MISSING, parent.file, f'no `mod {name}` is declared'))
    folder = parent.child_folder / name
    if declared['end'] == '{':
        start = declared.end()
        end = _top_level(parent.code[start - 1 :]).find('}') + start - 1
        inline = replace(parent, source=parent.source[start:end], code=parent.code[start:end])
        return Ok(replace(inline, child_folder=folder, path_folder=folder))
    path = _PATH_ATTRIBUTE_RE.search(parent.source, declared.start(), declared.end())
    if path is not None:
        file = parent.path_folder / path[1]
        places = [(file, file.parent)]
    else:
        places = [(folder.with_suffix('.rs'), folder), (folder / 'mod.rs', folder)]
    for file, child_folder in places:
        if file.is_file():
            return Ok(_open_file(file, child_folder))
    return Err(Refusal(RefusalCause.MODULE_FILE_MISSING, parent.file, f'`mod {name}` has no file {places[0][0]}'))


def _check_function(module: _Module, name: str) -> Outcome[Path, Refusal]:
    code = _top_level(module.code)
    functions = list(re.finditer(rf'{_ATTRIBUTES}(?:async\s+)?\bfn\s+{name}\b', code))
    if any(_TEST_ATTRIBUTE_RE.search(function['attributes']) for function in functions):
        return Ok(module.file)
    if functions:
        return Err(Refusal(RefusalCause.NOT_A_TEST, module.file, f'`fn {name}` has no #[test] and no #[tokio::test]'))
    if re.search(rf'\b(?:{"|".join(TEST_MACROS)})!\s*\([^;]*=>\s*{name}\b', code):
        return Ok(module.file)
    return Err(Refusal(RefusalCause.FUNCTION_MISSING, module.file, f'the module has no `fn {name}`'))


def find_cargo_test(repo_root: Path, entry: ManifestEntry) -> Outcome[Path, Refusal]:
    """The file that holds the test of a cargo entry. Reads the Cargo.toml files and the sources on the way only."""
    crate, test_path = parse_cargo_entry_id(entry.id)
    root = _target_root(repo_root, crate, entry)
    if isinstance(root, Err):
        return root
    module = _open_file(root.value, root.value.parent)
    *module_names, function = test_path.split('::')
    for name in module_names:
        child = _child_module(module, name)
        if isinstance(child, Err):
            return child
        module = child.value
    return _check_function(module, function)


def cargo_entry_problem(repo_root: Path, entry: ManifestEntry) -> str | None:
    """Why a cargo entry names no test, or None if it names one. The paths in the text are relative to `repo_root`."""
    match find_cargo_test(repo_root, entry):
        case Ok():
            return None
        case Err(error=refusal):
            return f'{refusal.cause.value}: {refusal.file}: {refusal.detail}'.replace(f'{repo_root}/', '')
