"""The `python` code blocks of the agent skill files, built into one module per page so that a block cannot drift from the client.

Skill files: `perennial/.agents/skills/perennial/*.md`. A page is checked in two steps: pyright (strict) over its module,
and an import of it. A block marked `run NAME` also names an `async def NAME(url: str) -> None` that the test calls
on a fresh test database.

# The rules of a block

A marker is a line `<!-- check: ... -->` directly above the opening fence (blank lines between are allowed).

- no marker: the block is chained. The blocks of a page, in order, form one module, so a block sees the names of the
  blocks above it. A name is defined once per page.
- `check: alone`: the block is a module of its own.
- `check: run NAME`: a chained block that defines `async def NAME(url: str) -> None`; the test runs it.
- `check: skip KIND -- reason`: the block is not built. KIND is `elided` (shortened on purpose), `partial` (uses
  names that the page does not define) or `defect` (wrong for the current API: to be fixed). The reason is required.

An unknown marker, a skip with no kind or no reason, a marker with no `python` fence under it and a fence that is
never closed are errors.
"""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

SKILL_DIR = Path(__file__).resolve().parents[1] / 'perennial' / '.agents' / 'skills' / 'perennial'
CLIENT_ROOT = Path(__file__).resolve().parents[1]
PYRIGHT = CLIENT_ROOT / '.venv' / 'bin' / 'pyright'

_MARKER = re.compile(r'^<!--\s*check:\s*(.*?)\s*-->\s*$')
_RUN_NAME = re.compile(r'^[a-z_][a-z0-9_]*$')


class SkipKind(Enum):
    ELIDED = 'elided'
    PARTIAL = 'partial'
    DEFECT = 'defect'


@dataclass(frozen=True)
class Chained:
    """A block that joins the module of its page."""


@dataclass(frozen=True)
class Alone:
    """A block that is a module of its own."""


@dataclass(frozen=True)
class Run:
    """A chained block whose function `name` the test calls."""

    name: str


@dataclass(frozen=True)
class Skip:
    kind: SkipKind
    reason: str


type BlockMode = Chained | Alone | Run | Skip


@dataclass(frozen=True)
class Block:
    page: str
    line: int
    source: str
    mode: BlockMode


@dataclass(frozen=True)
class SkillModule:
    """The source of one module, with the page line of each of its lines."""

    name: str
    page: str
    source: str
    page_lines: tuple[int, ...]
    run_names: tuple[str, ...]


def parse_marker(text: str, page: str, line: int) -> BlockMode:
    """Reads the text of a marker; raises `ValueError` with the page and the line for a bad marker."""
    if text == 'alone':
        return Alone()
    if text.startswith('run '):
        name = text[len('run ') :].strip()
        if not _RUN_NAME.match(name):
            raise ValueError(f'{page}:{line}: run marker needs a function name, got {name!r}')
        return Run(name)
    if text.startswith('skip '):
        head, separator, reason = text[len('skip ') :].partition(' -- ')
        kind_text = head.strip()
        kinds = {kind.value: kind for kind in SkipKind}
        if kind_text not in kinds or not separator or not reason.strip():
            raise ValueError(f'{page}:{line}: skip marker needs `skip KIND -- reason`, got {text!r}')
        return Skip(kinds[kind_text], reason.strip())
    raise ValueError(f'{page}:{line}: unknown check marker {text!r}')


def extract_blocks(page: str, text: str) -> list[Block]:
    """The `python` fences of one page, in order, with their modes."""
    blocks: list[Block] = []
    lines = text.splitlines()
    pending: tuple[int, BlockMode] | None = None
    index = 0
    while index < len(lines):
        raw = lines[index]
        marker = _MARKER.match(raw.strip())
        if marker is not None:
            if pending is not None:
                raise ValueError(f'{page}:{pending[0]}: marker with no python fence under it')
            pending = (index + 1, parse_marker(marker.group(1), page, index + 1))
            index += 1
            continue
        stripped = raw.strip()
        if stripped.startswith('```'):
            language = stripped[3:].strip()
            start = index + 1
            body: list[str] = []
            index += 1
            while index < len(lines) and lines[index].strip() != '```':
                body.append(lines[index])
                index += 1
            if index >= len(lines):
                raise ValueError(f'{page}:{start}: fence is never closed')
            if language == 'python':
                mode = pending[1] if pending is not None else Chained()
                blocks.append(Block(page, start + 1, '\n'.join(body) + '\n', mode))
            elif pending is not None:
                raise ValueError(f'{page}:{pending[0]}: marker with no python fence under it')
            pending = None
            index += 1
            continue
        if stripped != '' and pending is not None:
            raise ValueError(f'{page}:{pending[0]}: marker with no python fence under it')
        index += 1
    if pending is not None:
        raise ValueError(f'{page}:{pending[0]}: marker with no python fence under it')
    return blocks


def build_modules(page: str, blocks: list[Block]) -> list[SkillModule]:
    """One module for the chained blocks of the page, and one for each `alone` block."""
    stem = page.removesuffix('.md').replace('-', '_')
    modules: list[SkillModule] = []
    chained_lines: list[str] = []
    chained_page_lines: list[int] = []
    run_names: list[str] = []
    for block in blocks:
        body = block.source.splitlines()
        match block.mode:
            case Skip():
                continue
            case Alone():
                modules.append(
                    SkillModule(
                        f'skill_{stem}_line_{block.line}', page, block.source, tuple(range(block.line, block.line + len(body))), ()
                    )
                )
            case Run(name=name):
                run_names.append(name)
                chained_lines.extend(body)
                chained_page_lines.extend(range(block.line, block.line + len(body)))
            case Chained():
                chained_lines.extend(body)
                chained_page_lines.extend(range(block.line, block.line + len(body)))
    if chained_lines:
        modules.insert(
            0, SkillModule(f'skill_{stem}', page, '\n'.join(chained_lines) + '\n', tuple(chained_page_lines), tuple(run_names))
        )
    return modules


def skill_pages() -> list[Path]:
    return sorted(SKILL_DIR.glob('*.md'))


def all_modules(only: str | None = None) -> list[SkillModule]:
    modules: list[SkillModule] = []
    for path in skill_pages():
        if only is not None and path.name != only:
            continue
        blocks = extract_blocks(path.name, path.read_text(encoding='utf-8'))
        modules.extend(build_modules(path.name, blocks))
    return modules


def write_modules(modules: list[SkillModule], folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for module in modules:
        (folder / f'{module.name}.py').write_text(module.source, encoding='utf-8')
    config = {
        'typeCheckingMode': 'strict',
        'pythonVersion': '3.13',
        'extraPaths': [str(CLIENT_ROOT)],
        'venvPath': str(CLIENT_ROOT),
        'venv': '.venv',
        # An example shows names that it may not use again, and a page defines a name once.
        'reportUnusedImport': 'none',
        'reportUnusedVariable': 'none',
        'reportUnusedFunction': 'none',
        'reportUnusedClass': 'none',
        'reportUnusedExpression': 'none',
        'reportPrivateUsage': 'error',
    }
    (folder / 'pyrightconfig.json').write_text(json.dumps(config), encoding='utf-8')


def pyright_errors(modules: list[SkillModule], folder: Path) -> list[str]:
    """Runs pyright over the written modules; one line per error, with the page and the page line."""
    by_file = {str(folder / f'{module.name}.py'): module for module in modules}
    done = subprocess.run(
        [str(PYRIGHT), '--outputjson', '--project', str(folder)], capture_output=True, text=True, check=False, cwd=folder
    )
    report = json.loads(done.stdout)
    errors: list[str] = []
    for diagnostic in report['generalDiagnostics']:
        if diagnostic['severity'] != 'error':
            continue
        module = by_file.get(diagnostic['file'])
        if module is None:
            errors.append(f"{diagnostic['file']}: {diagnostic['message']}")
            continue
        module_line: int = int(diagnostic['range']['start']['line'])
        page_line: int = module.page_lines[module_line] if module_line < len(module.page_lines) else module_line + 1
        errors.append(f"{module.page}:{page_line}: {diagnostic['message']}")
    return errors
