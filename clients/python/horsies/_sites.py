"""Source sites of definitions and configuration parts, as the Python client captures them."""

from __future__ import annotations

import inspect
import types
from pathlib import Path
from typing import Any, cast

type SourceSite = tuple[str, int, int]


def normalize_file(file: str) -> str:
    """The file path as the API type writes it: relative to the working directory when absolute and inside it, with
    `/` separators and never a URL. Pure."""
    path = Path(file)
    if path.is_absolute():
        try:
            path = path.relative_to(Path.cwd().resolve())
        except ValueError:
            pass
    return path.as_posix()


def _column_at(file: str, line: int) -> int:
    """The 1-based column of the first non-space byte of `line` in `file`, or 1 when unavailable. Pure."""
    try:
        text = Path(file).read_text(encoding='utf-8')
    except OSError:
        return 1
    lines = text.splitlines()
    if line < 1 or line > len(lines):
        return 1
    row = lines[line - 1]
    return len(row) - len(row.lstrip()) + 1


def _site(file: str, line: int, column: int) -> SourceSite | None:
    if not file or line < 1 or column < 1:
        return None
    return normalize_file(file), line, column


def function_site(function: object) -> SourceSite | None:
    """The definition site of a decorated function: its code object file and first line, with the indent column.
    Pure: reads no source except for the column when the file is present."""
    code: Any = getattr(function, '__code__', None)
    if not isinstance(code, types.CodeType):
        return None
    try:
        file = inspect.getsourcefile(code) or code.co_filename
    except (OSError, TypeError):
        file = code.co_filename
    return _site(file, code.co_firstlineno, _column_at(file, code.co_firstlineno))


def class_site(cls: type[object]) -> SourceSite | None:
    """The definition site of a class: its first source line and indent column; none when source is unavailable."""
    try:
        lines, line = inspect.getsourcelines(cls)
    except (OSError, TypeError):
        return None
    if not lines:
        return None
    file = inspect.getsourcefile(cls) or inspect.getfile(cls)
    return _site(file, line, _column_at(file, line))


def caller_site(*, skip: int = 1) -> SourceSite | None:
    """The site of the first frame outside the `horsies` package at and above `skip` frames from this function.
    Pure: reads the interpreter frames only."""
    frame = inspect.currentframe()
    for _ in range(skip):
        frame = None if frame is None else frame.f_back
    while frame is not None and str(frame.f_globals.get('__name__', '')).startswith('horsies'):
        frame = frame.f_back
    if frame is None:
        return None
    code = frame.f_code
    position: tuple[int | None, int | None, int | None, int | None] | None = None
    try:
        position = tuple(code.co_positions())[frame.f_lasti // 2]
    except (IndexError, ValueError):
        position = None
    column = 1
    if position is not None:
        _, _, start_column, _ = position
        if start_column is not None and start_column >= 0:
            column = start_column + 1
    return _site(code.co_filename, frame.f_lineno, column)


def site_dict(site: SourceSite | None) -> dict[str, object] | None:
    """The bridge form of a site: `{file, line, column}` or `None` when not captured. Pure."""
    match site:
        case None:
            return None
        case (file, line, column):
            return {'file': file, 'line': line, 'column': column}


def source_site_of(value: object) -> SourceSite | None:
    """The captured `SourceSite` stored on a definition object, or `None`. Pure."""
    site: Any = getattr(value, '_site', None)
    if not isinstance(site, tuple):
        return None
    # SAFETY: a captured site is a `SourceSite`: a three-item tuple of file text, line and column.
    values = cast('tuple[object, ...]', site)
    try:
        file, line, column = values
    except ValueError:
        return None
    if isinstance(file, str) and isinstance(line, int) and isinstance(column, int):
        return file, line, column
    return None
