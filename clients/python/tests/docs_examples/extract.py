"""Extract the python code blocks of the docs and the skill files into checkable files.

The docs pyright check type-checks the examples that the docs show. This module
reads every page, applies the block markers, and writes the files of each page
into one folder per page. Pyright then runs over the written folders (``check.py``).

Markers. A marker is a comment on the line directly above the opening fence:
``<!-- check: skip KIND -- reason -->`` in ``.md`` and
``{/* check: skip KIND -- reason */}`` in ``.mdx``.

- No marker: the block is chained.
- ``check: alone``: the block is written to its own file and sees no other block.
- ``check: run NAME``: the block is chained, as with no marker. The name is the function that
  ``tests/skill_examples.py`` runs; this check only type-checks the block.
- ``check: skip KIND -- reason``: the block is not written. The kind and the
  reason are required. The kind says why the block is not checked:

  - ``elided``: the block shortens or abbreviates on purpose (pseudo-code, a
    signature, a deliberate wrong form).
  - ``partial``: the block is correct but relies on context that the page does
    not show (names that no block defines), or on a package that the project
    does not use.
  - ``defect``: the block is wrong for the current API. It is a known docs
    defect, to be fixed.

Files of a page. A chained block with ``title="name.py"`` on its fence is
appended to the file ``name.py`` of the page folder, so ``from tasks import x``
in ``app.py`` finds the ``tasks.py`` of the same page. Chained blocks without a
title are appended to ``chain.py`` in page order. An ``alone`` block is written
to ``alone_line<N>.py``. A file without a title that needs a function body
(top-level ``await`` or ``return``) is wrapped whole in an ``async def``.

A chained or ``alone`` block that does not parse is an error, so a new
fragment cannot enter the docs unmarked.

Run from ``clients/python``:
``uv run python -m tests.docs_examples.extract OUTPUT_DIR``.
Exit code 1 when an error is found, with one line per error.
"""

from __future__ import annotations

import ast
import re
import sys
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final, Generic, TypeVar, assert_never, final

T = TypeVar('T')
E = TypeVar('E')


@dataclass(frozen=True, slots=True)
class Ok(Generic[T]):
    value: T


@dataclass(frozen=True, slots=True)
class Err(Generic[E]):
    error: E


REPOSITORY_ROOT: Final = Path(__file__).resolve().parents[4]
DOC_ROOTS: Final = (
    Path('website') / 'src' / 'content' / 'docs',
    Path('clients') / 'python' / 'perennial' / '.agents' / 'skills',
)
PAGE_SUFFIXES: Final = frozenset({'.md', '.mdx'})
# The changelog shows past versions and has a twin file in the repo root.
HISTORY_PAGES: Final = frozenset({'changelog.md'})
UNTITLED_CHAIN_FILE: Final = 'chain.py'

_FENCE: Final = re.compile(r'^(?P<indent>\s*)```(?P<lang>\w*)(?P<info>.*)$')
_TITLE: Final = re.compile(r'title="(?P<title>[^"]+)"')
_MARKER_LINE: Final = re.compile(
    r'^\s*(?:<!--\s*check:(?P<html>.*?)-->|\{/\*\s*check:(?P<mdx>.*?)\*/\})\s*$'
)
_MARKER_BODY: Final = re.compile(
    r'^\s*(?P<kind>\w+)(?:\s+(?P<skip_kind>\w+))?\s*(?:--\s*(?P<reason>.*?))?\s*$'
)
_MARKER_START: Final = ('<!-- check:', '{/* check:')


class BlockMode(Enum):
    CHAINED = 'chained'
    ALONE = 'alone'
    SKIP_ELIDED = 'skip elided'
    SKIP_PARTIAL = 'skip partial'
    SKIP_DEFECT = 'skip defect'


SKIP_MODES: Final = frozenset(
    {BlockMode.SKIP_ELIDED, BlockMode.SKIP_PARTIAL, BlockMode.SKIP_DEFECT}
)


@dataclass(frozen=True, slots=True)
class Block:
    """One python code block: its page, fence line, mode, file title and code."""

    page: Path
    line: int
    mode: BlockMode
    title: str | None
    code: str


@dataclass(frozen=True, slots=True)
class UnknownMarker:
    page: Path
    line: int
    text: str

    def message(self) -> str:
        return f'{self.page}:{self.line}: unknown check marker: {self.text!r}'


@dataclass(frozen=True, slots=True)
class SkipWithoutReason:
    page: Path
    line: int

    def message(self) -> str:
        return f'{self.page}:{self.line}: "check: skip" needs a reason: "check: skip KIND -- reason"'


@dataclass(frozen=True, slots=True)
class SkipWithoutKind:
    page: Path
    line: int

    def message(self) -> str:
        return (
            f'{self.page}:{self.line}: "check: skip" needs a kind: '
            '"check: skip elided|partial|defect -- reason"'
        )


@dataclass(frozen=True, slots=True)
class MarkerWithoutPythonFence:
    page: Path
    line: int

    def message(self) -> str:
        return f'{self.page}:{self.line}: check marker is not followed by a python fence'


@dataclass(frozen=True, slots=True)
class UnclosedFence:
    page: Path
    line: int

    def message(self) -> str:
        return f'{self.page}:{self.line}: the fence has no closing fence'


@dataclass(frozen=True, slots=True)
class UnparsableBlock:
    page: Path
    line: int
    cause: str

    def message(self) -> str:
        return (
            f'{self.page}:{self.line}: block does not parse ({self.cause}). '
            'Fix it, or mark it with "check: skip KIND -- reason".'
        )


@dataclass(frozen=True, slots=True)
class UnreadablePage:
    page: Path
    cause: str

    def message(self) -> str:
        return f'{self.page}: page not read ({self.cause})'


@final
@dataclass(frozen=True, slots=True)
class MissingDocRoot:
    root: Path

    def message(self) -> str:
        return f'{self.root.as_posix()}: docs root folder is missing'


@final
@dataclass(frozen=True, slots=True)
class NoPagesFound:
    roots: tuple[Path, ...]

    def message(self) -> str:
        joined = ', '.join(root.as_posix() for root in self.roots)
        return f'no docs pages found under {joined}'


@final
@dataclass(frozen=True, slots=True)
class NoBlocksFound:
    page_count: int

    def message(self) -> str:
        return f'no checkable python blocks found across {self.page_count} pages'


ExtractError = (
    UnknownMarker
    | SkipWithoutKind
    | SkipWithoutReason
    | MarkerWithoutPythonFence
    | UnclosedFence
    | UnparsableBlock
    | UnreadablePage
    | MissingDocRoot
    | NoPagesFound
    | NoBlocksFound
)


def describe_error(error: ExtractError) -> str:
    match error:
        case (
            UnknownMarker()
            | SkipWithoutKind()
            | SkipWithoutReason()
            | MarkerWithoutPythonFence()
            | UnclosedFence()
            | UnparsableBlock()
            | UnreadablePage()
            | MissingDocRoot()
            | NoPagesFound()
            | NoBlocksFound()
        ):
            return error.message()
        case _:
            assert_never(error)


def _skip_mode(
    page: Path, line: int, skip_kind: str, text: str
) -> Ok[BlockMode] | Err[UnknownMarker | SkipWithoutKind | SkipWithoutReason]:
    match skip_kind:
        case 'elided':
            return Ok(BlockMode.SKIP_ELIDED)
        case 'partial':
            return Ok(BlockMode.SKIP_PARTIAL)
        case 'defect':
            return Ok(BlockMode.SKIP_DEFECT)
        case _:
            return Err(UnknownMarker(page=page, line=line, text=text.strip()))


def _parse_marker(
    page: Path, line: int, text: str
) -> Ok[BlockMode] | Err[UnknownMarker | SkipWithoutKind | SkipWithoutReason]:
    found = _MARKER_LINE.match(text)
    if found is None:
        return Err(UnknownMarker(page=page, line=line, text=text.strip()))
    body = found.group('html') if found.group('html') is not None else found.group('mdx')
    parsed = _MARKER_BODY.match(body)
    if parsed is None:
        return Err(UnknownMarker(page=page, line=line, text=text.strip()))
    reason = parsed.group('reason')
    skip_kind = parsed.group('skip_kind')
    match parsed.group('kind'):
        case 'alone' if skip_kind is None:
            return Ok(BlockMode.ALONE)
        case 'run' if skip_kind is not None and not reason:
            return Ok(BlockMode.CHAINED)
        case 'skip' if skip_kind is None:
            return Err(SkipWithoutKind(page=page, line=line))
        case 'skip' if not reason:
            return Err(SkipWithoutReason(page=page, line=line))
        case 'skip':
            assert skip_kind is not None, text
            return _skip_mode(page, line, skip_kind, text)
        case _:
            return Err(UnknownMarker(page=page, line=line, text=text.strip()))


def _dedent(lines: list[str], indent: str) -> str:
    return '\n'.join(line[len(indent) :] if line.startswith(indent) else line for line in lines)


def _title_of(info: str) -> str | None:
    found = _TITLE.search(info)
    return None if found is None else found.group('title')


def _unparsable_blocks(page: Path, blocks: list[Block]) -> list[ExtractError]:
    found: list[ExtractError] = []
    for block in blocks:
        if block.mode in SKIP_MODES:
            continue
        try:
            ast.parse(block.code)
        except SyntaxError as exc:
            found.append(UnparsableBlock(page=page, line=block.line, cause=exc.msg))
    return found


def read_blocks(page: Path, text: str) -> Ok[tuple[Block, ...]] | Err[tuple[ExtractError, ...]]:
    """Return the python blocks of one page, with their modes.

    Fails on an unknown marker, a skip without a kind or a reason, a marker that
    is not directly above a python fence, a fence that no closing fence ends, or an
    unskipped block that does not parse. A marker or fence error stops the read at once. Unparsable blocks are all reported.
    """
    lines = text.split('\n')
    blocks: list[Block] = []
    index = 0
    pending: tuple[int, BlockMode] | None = None
    while index < len(lines):
        raw = lines[index]
        if raw.lstrip().startswith(_MARKER_START):
            if pending is not None:
                return Err((MarkerWithoutPythonFence(page=page, line=pending[0]),))
            match _parse_marker(page, index + 1, raw):
                case Err(error):
                    return Err((error,))
                case Ok(mode):
                    pending = (index + 1, mode)
            index += 1
            continue
        fence = _FENCE.match(raw)
        if fence is None:
            if pending is not None and raw.strip():
                return Err((MarkerWithoutPythonFence(page=page, line=pending[0]),))
            index += 1
            continue
        end = index + 1
        while end < len(lines) and not lines[end].strip().startswith('```'):
            end += 1
        if end == len(lines):
            return Err((UnclosedFence(page=page, line=index + 1),))
        if fence.group('lang') in ('python', 'py'):
            blocks.append(
                Block(
                    page=page,
                    line=index + 1,
                    mode=pending[1] if pending is not None else BlockMode.CHAINED,
                    title=_title_of(fence.group('info')),
                    code=_dedent(lines[index + 1 : end], fence.group('indent')),
                )
            )
        elif pending is not None:
            return Err((MarkerWithoutPythonFence(page=page, line=pending[0]),))
        pending = None
        index = end + 1
    if pending is not None:
        return Err((MarkerWithoutPythonFence(page=page, line=pending[0]),))
    unparsable = _unparsable_blocks(page, blocks)
    if unparsable:
        return Err(tuple(unparsable))
    return Ok(tuple(blocks))


@dataclass(frozen=True)
class RunsAsWritten:
    """The code compiles at module level."""


@dataclass(frozen=True)
class NeedsFunctionBody:
    """The code does not compile at module level: it uses ``await`` or ``return`` outside a function."""

    compile_error: str


def _function_body_need(code: str) -> RunsAsWritten | NeedsFunctionBody:
    """Compiles the code at module level. It runs no code."""
    try:
        compile(code, '<block>', 'exec')
    except SyntaxError as error:
        return NeedsFunctionBody(compile_error=str(error))
    return RunsAsWritten()


def _wrap_in_async_function(text: str) -> str:
    indented = '\n'.join(f'    {line}' if line else line for line in text.split('\n'))
    return f'async def _example() -> None:\n{indented}\n'


def _file_name(block: Block) -> str | None:
    """The file of the block inside its page folder; None for a skipped block."""
    match block.mode:
        case BlockMode.SKIP_ELIDED | BlockMode.SKIP_PARTIAL | BlockMode.SKIP_DEFECT:
            return None
        case BlockMode.ALONE:
            return f'alone_line{block.line}.py'
        case BlockMode.CHAINED:
            return UNTITLED_CHAIN_FILE if block.title is None else block.title
        case _:
            assert_never(block.mode)


def render_page_files(blocks: tuple[Block, ...]) -> dict[str, str]:
    """Map file name (inside the page folder) to file text for the blocks of ONE page.

    Each block follows a ``# source: path:line`` line, which ``check.py`` reads to
    map a finding back to the page.
    """
    bodies: dict[str, str] = {}
    wrapped: set[str] = set()
    for block in blocks:
        name = _file_name(block)
        if name is None:
            continue
        bodies[name] = (
            bodies.get(name, '') + f'# source: {block.page.as_posix()}:{block.line}\n{block.code}\n\n'
        )
        if block.title is None and isinstance(_function_body_need(block.code), NeedsFunctionBody):
            wrapped.add(name)
    return {
        name: _wrap_in_async_function(body) if name in wrapped else body
        for name, body in bodies.items()
    }


def page_folder_name(page: Path) -> str:
    return re.sub(r'\W+', '_', page.with_suffix('').as_posix()).strip('_')


def missing_doc_roots(repo_root: Path) -> tuple[MissingDocRoot, ...]:
    """Return an error for each configured docs root that is missing or not a directory."""
    return tuple(MissingDocRoot(root=root) for root in DOC_ROOTS if not (repo_root / root).is_dir())


def find_pages(repo_root: Path) -> tuple[Path, ...]:
    """Return the repo-relative paths of every docs page and skill file."""
    found: list[Path] = []
    for root in DOC_ROOTS:
        found.extend(
            path.relative_to(repo_root)
            for path in sorted((repo_root / root).rglob('*'))
            if path.is_file() and path.suffix in PAGE_SUFFIXES and path.name not in HISTORY_PAGES
        )
    return tuple(found)


def read_all_blocks(
    repo_root: Path,
) -> tuple[Ok[tuple[Block, ...]] | Err[tuple[ExtractError, ...]], ...]:
    """Read every page, in a fixed order. A page that cannot be read is an error."""
    reads: list[Ok[tuple[Block, ...]] | Err[tuple[ExtractError, ...]]] = []
    for page in find_pages(repo_root):
        try:
            text = (repo_root / page).read_text(encoding='utf-8')
        except (OSError, UnicodeDecodeError) as exc:
            reads.append(Err((UnreadablePage(page=page, cause=str(exc)),)))
            continue
        reads.append(read_blocks(page, text))
    return tuple(reads)


def extract_all(repo_root: Path, output_dir: Path) -> tuple[ExtractError, ...]:
    """Write one folder per page with blocks to ``output_dir``. Return all errors.

    Folders of an earlier run are removed first, so no file of an earlier run is
    checked again. Only folders that this module wrote (they hold a marker file) are removed.
    Fails if any configured docs root is missing, if no pages are found, or if no checkable
    python blocks are written across the readable pages.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    for stale in output_dir.glob('*/.docs_page'):
        for file in stale.parent.iterdir():
            file.unlink()
        stale.parent.rmdir()
    missing = missing_doc_roots(repo_root)
    if missing:
        return missing
    pages = find_pages(repo_root)
    if not pages:
        return (NoPagesFound(roots=DOC_ROOTS),)
    errors: list[ExtractError] = []
    written_files = 0
    for read in read_all_blocks(repo_root):
        match read:
            case Err(page_errors):
                errors.extend(page_errors)
            case Ok(blocks):
                files = render_page_files(blocks)
                if not files:
                    continue
                folder = output_dir / page_folder_name(blocks[0].page)
                folder.mkdir()
                (folder / '.docs_page').write_text('')
                for name, text in files.items():
                    (folder / name).write_text(text)
                written_files += len(files)
    if not errors and written_files == 0:
        return (NoBlocksFound(page_count=len(pages)),)
    return tuple(errors)


def count_modes(repo_root: Path) -> dict[BlockMode, int]:
    """Count the blocks of every readable page by mode."""
    counts = {mode: 0 for mode in BlockMode}
    for read in read_all_blocks(repo_root):
        match read:
            case Ok(blocks):
                for block in blocks:
                    counts[block.mode] += 1
            case Err():
                continue
    return counts


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print('usage: extract.py OUTPUT_DIR', file=sys.stderr)
        return 2
    errors = extract_all(REPOSITORY_ROOT, Path(argv[1]))
    for error in errors:
        print(describe_error(error), file=sys.stderr)
    counts = count_modes(REPOSITORY_ROOT)
    print(', '.join(f'{mode.value}: {count}' for mode, count in counts.items()))
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
