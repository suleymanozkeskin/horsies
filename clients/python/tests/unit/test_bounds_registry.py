"""The bounds registry `crossclient/bounds.toml` against the library code of the Python client.

Every number literal of the library code (other than 0, 1 and -1) is one of two things:
- the initializer of a named constant (ALL_CAPS) that the registry lists as a use of a bound, with the exact text of
  the initializer; or
- a structural number (a unit factor, a bit layout, a code of a closed enum, a position) that the registry lists with
  its scope and its reason.

A literal that is neither fails here. A registry entry whose place no longer exists in the code fails here too.
The generated catalog (`perennial/_catalog`) is a mirror of the core and is not scanned.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import tomllib
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

import pytest

REPOSITORY_ROOT: Final[Path] = Path(__file__).resolve().parents[4]
REGISTRY_PATH: Final[Path] = REPOSITORY_ROOT / 'crossclient' / 'bounds.toml'
INVENTORY_PATH: Final[Path] = REPOSITORY_ROOT / 'crossclient' / 'bounds_core_inventory.tsv'
INVENTORY_SCRIPT: Final[Path] = REPOSITORY_ROOT / 'crossclient' / 'list_rust_constants.py'
LIBRARY_ROOT: Final[Path] = REPOSITORY_ROOT / 'clients' / 'python' / 'perennial'
LIBRARY_PREFIX: Final[str] = 'clients/python/perennial/'
GENERATED_FOLDER: Final[str] = '_catalog'
PLAIN_NUMBERS: Final[frozenset[int]] = frozenset({0, 1, -1})
CONSTANT_NAME: Final[re.Pattern[str]] = re.compile(r'^_?[A-Z][A-Z0-9_]*$')
MODULE_SCOPE: Final[str] = '<module>'
PURE_NUMBER: Final[re.Pattern[str]] = re.compile(r'^-?[0-9][0-9_]*(\.[0-9_]+)?$')

KINDS: Final[frozenset[str]] = frozenset(
    {'PROTOCOL', 'STORAGE', 'RESOURCE', 'DEFAULT', 'TIMING', 'CALLER_CAP', 'ENGINE_TUNING'}
)
STATUSES: Final[frozenset[str]] = frozenset({'reasoned', 'open'})
LANGUAGES: Final[frozenset[str]] = frozenset(
    {'core', 'rust', 'python', 'typescript', 'python-generated', 'typescript-generated'}
)
SCANNED_LANGUAGES: Final[frozenset[str]] = frozenset({'python', 'typescript'})
TEXT_CHECKED_LANGUAGES: Final[frozenset[str]] = LANGUAGES - SCANNED_LANGUAGES
CLIENT_LANGUAGES: Final[frozenset[str]] = frozenset(
    {'python', 'typescript', 'python-generated', 'typescript-generated'}
)
UNITS: Final[frozenset[str]] = frozenset(
    {
        'bytes',
        'count',
        'levels',
        'seconds',
        'milliseconds',
        'microseconds',
        'days',
        'priority',
        'version',
        'handlers',
        'depth',
        'threshold',
        'exit code',
    }
)

type Scalar = int | float | str


@dataclass(frozen=True, slots=True)
class Use:
    """One place that holds a bound."""

    language: str
    file: str
    name: str
    expr: str
    unit: str | None


@dataclass(frozen=True, slots=True)
class Bound:
    """One quantity of the registry."""

    name: str
    value: Scalar
    unit: str
    kind: str
    status: str
    reason: str
    reason_source: str
    question: str
    no_limit: str
    uses: tuple[Use, ...]


@dataclass(frozen=True, slots=True)
class Structural:
    """Numbers of one file that are not bounds."""

    language: str
    file: str
    scopes: tuple[str, ...]
    values: tuple[Scalar, ...]
    reason: str


@dataclass(frozen=True, slots=True)
class Registry:
    bounds: tuple[Bound, ...]
    structural: tuple[Structural, ...]


@dataclass(frozen=True, slots=True)
class FoundLiteral:
    """One number literal of the library code and where it stands."""

    file: str
    line: int
    value: int | float
    scope: str
    constant_name: str | None
    constant_text: str | None


def _text(row: dict[str, object], key: str) -> str:  # SAFETY: a row of the bounds registry is a TOML table: text keys, values of the types that `_text`, `_rows` and the loader check one by one
    value = row.get(key, '')
    assert isinstance(value, str), f'{key} of {row} is not text'
    return value


def _rows(row: dict[str, object], key: str) -> list[dict[str, object]]:  # SAFETY: a row of the bounds registry is a TOML table: text keys, values of the types that `_text`, `_rows` and the loader check one by one
    value = row.get(key, [])
    assert isinstance(value, list), f'{key} of {row} is not a list'
    return cast('list[dict[str, object]]', value)  # SAFETY: a TOML array of tables, as `tomllib` parses it; the registry file declares its shape


def load_registry() -> Registry:
    parsed = cast('dict[str, object]', tomllib.loads(REGISTRY_PATH.read_text(encoding='utf-8')))  # SAFETY: `tomllib.loads` gives a table: a dict with text keys
    bounds: list[Bound] = []
    for raw in cast('list[dict[str, object]]', parsed['bound']):  # SAFETY: a TOML array of tables, as `tomllib` parses it; the registry file declares its shape
        uses = tuple(
            Use(
                language=_text(use, 'language'),
                file=_text(use, 'file'),
                name=_text(use, 'name'),
                expr=_text(use, 'expr'),
                unit=_text(use, 'unit') or None,
            )
            for use in _rows(raw, 'uses')
        )
        value = raw['value']
        assert isinstance(value, (int, float, str)), f'value of {raw["name"]} is not a number or a text'
        bounds.append(
            Bound(
                name=_text(raw, 'name'),
                value=value,
                unit=_text(raw, 'unit'),
                kind=_text(raw, 'kind'),
                status=_text(raw, 'status'),
                reason=_text(raw, 'reason'),
                reason_source=_text(raw, 'reason_source'),
                question=_text(raw, 'question'),
                no_limit=_text(raw, 'no_limit'),
                uses=uses,
            )
        )
    structural = tuple(
        Structural(
            language=_text(raw, 'language'),
            file=_text(raw, 'file'),
            scopes=tuple(cast('list[str]', raw['scopes'])),  # SAFETY: `scopes` is a TOML array of texts in the registry file
            values=tuple(cast('list[Scalar]', raw['values'])),  # SAFETY: `values` is a TOML array of numbers in the registry file
            reason=_text(raw, 'reason'),
        )
        for raw in cast('list[dict[str, object]]', parsed['structural'])  # SAFETY: a TOML array of tables, as `tomllib` parses it; the registry file declares its shape
    )
    return Registry(bounds=tuple(bounds), structural=structural)


def library_files() -> list[Path]:
    return sorted(
        path for path in LIBRARY_ROOT.rglob('*.py') if GENERATED_FOLDER not in path.relative_to(LIBRARY_ROOT).parts
    )


def _scope_of(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> str:
    names: list[str] = []
    current: ast.AST | None = parents.get(node)
    while current is not None:
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.append(current.name)
        current = parents.get(current)
    return '.'.join(reversed(names)) if names else MODULE_SCOPE


def _constant_of(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> tuple[str | None, str | None]:
    """The ALL_CAPS name and the initializer text of the assignment that holds `node`, if there is one."""
    current: ast.AST | None = node
    while current is not None:
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            return None, None
        if isinstance(current, ast.AnnAssign) and isinstance(current.target, ast.Name) and current.value is not None:
            if CONSTANT_NAME.match(current.target.id):
                return current.target.id, ast.unparse(current.value)
            return None, None
        if isinstance(current, ast.Assign) and len(current.targets) == 1:
            target = current.targets[0]
            if isinstance(target, ast.Name) and CONSTANT_NAME.match(target.id):
                return target.id, ast.unparse(current.value)
            return None, None
        current = parents.get(current)
    return None, None


def _is_plain(value: object) -> bool:  # SAFETY: `value` is a literal that the scan read from a source file, of any type; the function accepts only the plain numbers
    if isinstance(value, bool):
        return True
    if isinstance(value, int):
        return value in PLAIN_NUMBERS
    return isinstance(value, float) and value == 0.0


def scan_library() -> list[FoundLiteral]:
    found: list[FoundLiteral] = []
    for path in library_files():
        tree = ast.parse(path.read_text(encoding='utf-8'))
        parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
        relative = LIBRARY_PREFIX + path.relative_to(LIBRARY_ROOT).as_posix()
        for node in ast.walk(tree):
            if not isinstance(node, ast.Constant):
                continue
            value = node.value
            if not isinstance(value, (int, float)) or _is_plain(value):
                continue
            name, text = _constant_of(node, parents)
            found.append(FoundLiteral(relative, node.lineno, value, _scope_of(node, parents), name, text))
    return found


def _normalize(text: str) -> str:
    return re.sub(r'(?<=\d)_(?=\d)', '', re.sub(r'\s+', '', text)).replace("'", '"')


def _uses_of(registry: Registry, language: str) -> list[tuple[Bound, Use]]:
    return [(bound, use) for bound in registry.bounds for use in bound.uses if use.language == language]


def _structural_rows(registry: Registry) -> list[Structural]:
    return [row for row in registry.structural if row.language == 'python']


def test_every_number_literal_of_the_library_is_a_registered_constant_or_a_listed_structural_number() -> None:
    registry = load_registry()
    constants = {(use.file, use.name) for _, use in _uses_of(registry, 'python')}
    structural = {
        (row.file, scope, value) for row in _structural_rows(registry) for scope in row.scopes for value in row.values
    }
    unexplained: list[str] = []
    for literal in scan_library():
        if literal.constant_name is not None:
            if (literal.file, literal.constant_name) in constants:
                continue
            if (literal.file, literal.constant_name, literal.value) in structural:
                continue
            unexplained.append(
                f'{literal.file}:{literal.line}: constant {literal.constant_name} holds {literal.value}; list it in a bound of crossclient/bounds.toml'
            )
        elif (literal.file, literal.scope, literal.value) not in structural:
            unexplained.append(
                f'{literal.file}:{literal.line}: the number {literal.value} in {literal.scope} is not a named constant; name it and list it as a bound, or list it as structural'
            )
    assert not unexplained, '\n'.join(unexplained)


def test_every_registered_python_use_exists_with_the_initializer_that_the_registry_states() -> None:
    registry = load_registry()
    initializers: dict[tuple[str, str], str] = {}
    for literal in scan_library():
        if literal.constant_name is not None and literal.constant_text is not None:
            initializers[(literal.file, literal.constant_name)] = literal.constant_text
    problems: list[str] = []
    for bound, use in _uses_of(registry, 'python'):
        actual = initializers.get((use.file, use.name))
        if actual is None:
            problems.append(f'{bound.name}: {use.file} has no constant {use.name} with a number in its initializer')
        elif _normalize(actual) != _normalize(use.expr):
            problems.append(f'{bound.name}: {use.name} holds `{actual}` in the code and `{use.expr}` in the registry')
    assert not problems, '\n'.join(problems)


def test_every_structural_python_entry_still_matches_a_literal_of_the_code() -> None:
    registry = load_registry()
    seen = {
        (literal.file, literal.scope if literal.constant_name is None else literal.constant_name, literal.value)
        for literal in scan_library()
    }
    stale: list[str] = []
    for row in _structural_rows(registry):
        for scope in row.scopes:
            if not any((row.file, scope, value) in seen for value in row.values):
                stale.append(f'{row.file}: scope {scope} holds none of the numbers {row.values}')
        for value in row.values:
            if not any((row.file, scope, value) in seen for scope in row.scopes):
                stale.append(f'{row.file}: the number {value} is in none of the scopes {row.scopes}')
    assert not stale, '\n'.join(stale)


def test_the_registry_states_its_reasons_and_closed_sets() -> None:
    registry = load_registry()
    names = Counter(bound.name for bound in registry.bounds)
    assert [name for name, count in names.items() if count > 1] == []
    problems: list[str] = []
    for bound in registry.bounds:
        if bound.kind not in KINDS:
            problems.append(f'{bound.name}: kind {bound.kind} is not one of {sorted(KINDS)}')
        if bound.unit not in UNITS:
            problems.append(f'{bound.name}: unit {bound.unit} is not one of {sorted(UNITS)}')
        if bound.status not in STATUSES:
            problems.append(f'{bound.name}: status {bound.status} is not one of {sorted(STATUSES)}')
        if bound.status == 'reasoned' and not bound.reason.strip():
            problems.append(f'{bound.name}: a reasoned bound states its reason')
        if bound.status == 'reasoned' and not bound.reason_source.strip():
            problems.append(f'{bound.name}: a reasoned bound names where the reason is written')
        if bound.status == 'open' and not bound.question.strip():
            problems.append(f'{bound.name}: an open bound states its question, with the facts')
        if bound.kind == 'CALLER_CAP' and not bound.no_limit.strip():
            problems.append(f'{bound.name}: a cap on a caller choice states its no-limit form, or why there is none')
        if not bound.uses:
            problems.append(f'{bound.name}: a bound lists at least one place that uses it')
        for use in bound.uses:
            if use.language not in LANGUAGES:
                problems.append(f'{bound.name}: use language {use.language} is not one of {sorted(LANGUAGES)}')
    for row in registry.structural:
        if not row.reason.strip():
            problems.append(f'{row.file}: a structural number states its reason')
    assert not problems, '\n'.join(problems)


def test_one_quantity_has_one_value_in_the_python_and_typescript_clients() -> None:
    registry = load_registry()
    problems: list[str] = []
    for bound in registry.bounds:
        for use in bound.uses:
            if use.language not in CLIENT_LANGUAGES:
                continue
            text = use.expr.strip()
            same_unit = (use.unit or bound.unit) == bound.unit
            if same_unit and PURE_NUMBER.match(text) and float(text.replace('_', '')) != float(bound.value):
                problems.append(f'{bound.name}: {use.file} holds {text}, the registry value is {bound.value}')
    assert not problems, '\n'.join(problems)


def test_every_core_rust_and_generated_use_names_a_constant_that_holds_the_stated_text() -> None:
    registry = load_registry()
    problems: list[str] = []
    for bound in registry.bounds:
        for use in bound.uses:
            if use.language not in TEXT_CHECKED_LANGUAGES:
                continue
            path = REPOSITORY_ROOT / use.file
            if not path.is_file():
                problems.append(f'{bound.name}: {use.file} does not exist')
                continue
            lines = [
                line for line in path.read_text(encoding='utf-8').splitlines() if use.name in line and use.expr in line
            ]
            if not lines:
                problems.append(f'{bound.name}: {use.file} has no line with {use.name} and `{use.expr}`')
    assert not problems, '\n'.join(problems)


def test_the_inventory_of_rust_constants_lists_the_current_code_and_the_registry() -> None:
    run = subprocess.run([sys.executable, '-I', str(INVENTORY_SCRIPT)], capture_output=True, text=True, check=False)
    assert run.returncode == 0, run.stderr
    assert run.stdout == INVENTORY_PATH.read_text(encoding='utf-8'), (
        'crossclient/bounds_core_inventory.tsv is stale: run '
        '`python3 crossclient/list_rust_constants.py > crossclient/bounds_core_inventory.tsv`'
    )


GATES: Final[dict[str, str]] = {
    'the plain gate': '#[cfg(test)]',
    'the gate for the tests of another crate': '#[cfg(any(test, feature = "test-support"))]',
}


@pytest.mark.parametrize('gate', GATES.values(), ids=GATES.keys())
def test_the_list_of_constants_leaves_out_a_gated_item_and_nothing_after_it(tmp_path: Path, gate: str) -> None:
    source = tmp_path / 'core/src'
    (source / 'helpers').mkdir(parents=True)
    (tmp_path / 'crossclient').mkdir()
    (tmp_path / 'scripts').mkdir()
    (tmp_path / 'core' / 'tests' / 'fixtures').mkdir(parents=True)
    (tmp_path / 'core' / 'tests' / 'fixtures' / 'crates.toml').write_text('[[crate]]\nfolder = "core"\n', encoding='utf-8')
    (tmp_path / 'crossclient' / 'bounds.toml').write_text('bound = []\n', encoding='utf-8')
    for name in ('move_core_module.py', 'rust_gates.py'):
        (tmp_path / 'scripts' / name).write_text((REPOSITORY_ROOT / 'scripts' / name).read_text(encoding='utf-8'), encoding='utf-8')
    script = tmp_path / 'crossclient' / INVENTORY_SCRIPT.name
    script.write_text(INVENTORY_SCRIPT.read_text(encoding='utf-8'), encoding='utf-8')
    (source / 'lib.rs').write_text(
        f"""const BEFORE: u32 = 1;
{gate}
/// A brace in a text ends nothing: "}}".
const GATED: u32 = 2;
{gate}
mod inline {{
    const IN_A_GATED_MODULE: u32 = 3;
}}
{gate}
mod helpers;
struct Held {{
    {gate}
    seen: Vec<(u8, u8)>,
}}
const AFTER: u32 = 4;
""",
        encoding='utf-8',
    )
    (source / 'helpers.rs').write_text('mod deeper;\nconst OF_THE_HELPERS: u32 = 5;\n', encoding='utf-8')
    (source / 'helpers' / 'deeper.rs').write_text('const BELOW_THE_HELPERS: u32 = 6;\n', encoding='utf-8')

    run = subprocess.run([sys.executable, '-I', str(script)], capture_output=True, text=True, check=False)

    assert run.returncode == 0, run.stderr
    assert [row.split('\t')[1] for row in run.stdout.splitlines()[1:]] == ['AFTER', 'BEFORE']
