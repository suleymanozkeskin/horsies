#!/usr/bin/env python3
"""Write the function section of the run table migration from the newest texts of the chain.

Usage (from the repository root):
    python3 tools/run-tables-migration/generate.py            write the section
    python3 tools/run-tables-migration/generate.py --check    exit 1 when the file differs

The migration (`MIGRATION_PATH`) renames the workflow tables and their columns, maps the run
states, and replaces `is_subworkflow` by `node_kind`. Every SQL function whose body names a
renamed table or column, or reads a changed run state or node kind, must be created again in
that migration. This script makes each of those texts from the newest text of the function in
the chain, so the reviewer reads one diff per function against its newest text:

1. Find every `CREATE FUNCTION` and `DROP FUNCTION` line of `core/baseline/*.sql` and
   `core/migrations/*.sql` with `git grep` (tracked files of the working tree). The migration
   itself is left out, so a rerun reads the same chain. A function whose last line in chain
   order is a CREATE is live; that CREATE is its newest text.
2. Select each live function whose newest text holds a renamed name in its code (`edits.py`:
   `IDENTIFIER_RENAMES`, `LITERAL_RENAMES`), or that `edits.py` names (`FUNCTION_EDITS`).
3. Make the new text: `CREATE OR REPLACE FUNCTION`. The head (the text before the body's dollar
   quote: parameters, result columns, options) takes the table renames only, so the parameter and
   result names of each function stay as they are. The body takes the identifier renames in code
   (never in a quoted literal or a comment) and the literal renames on whole quoted literals.
   Comments take the table renames. Then the edits of `FUNCTION_EDITS` apply, each an exact text
   with the number of times it occurs.
4. Check the result: no code token of `RESIDUE_TOKENS` is left in the body unless `FUNCTION_EDITS`
   keeps it with a count (`keep`), and every edit applied its count.
5. Write the functions, in chain order of their newest text, between the two marker lines of
   the migration.

Effects: reads the chain through `git grep` and the working tree; writes only the migration
file (not with `--check`). Exit status: 0 done or equal; 1 `--check` found a difference; 2 a
read failed or a marker is missing; 3 an edit, a keep or a residue check failed (each message
names the function and the text).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final

sys.path.insert(0, str(Path(__file__).resolve().parent))

import edits  # noqa: E402  (the data module next to this file)

MIGRATION_PATH: Final = Path("core/migrations/1030_run_tables.sql")
CHAIN_DIRECTORIES: Final = ("core/baseline", "core/migrations")
BEGIN_MARKER: Final = "-- BEGIN FUNCTIONS made by tools/run-tables-migration/generate.py"
END_MARKER: Final = "-- END FUNCTIONS made by tools/run-tables-migration/generate.py"
MAX_STATEMENT_LINES: Final = 2000  # bound of one CREATE FUNCTION statement
MAX_HEAD_LINES: Final = 200  # bound of the lines before the body opens
DEFINITION: Final = re.compile(
    r"^(?P<path>[^:]+):(?P<line>[0-9]+):(?P<verb>CREATE (?:OR REPLACE )?FUNCTION|DROP FUNCTION(?: IF EXISTS)?) "
    r"(?P<name>[a-z_][a-z0-9_]*)"
)
DOLLAR_TAG: Final = re.compile(r"\bAS (\$[a-z_]*\$)")
TOKEN_BOUNDARY_BEFORE: Final = r"(?<![A-Za-z0-9_$])"
TOKEN_BOUNDARY_AFTER: Final = r"(?![A-Za-z0-9_])"


class ReadFailure(Exception):
    """git or a file read failed, or the migration has no markers."""


class EditFailure(Exception):
    """An edit, a keep or the residue check did not hold."""


@dataclass(frozen=True)
class Definition:
    """One CREATE or DROP line of a function in the chain."""

    path: str
    line: int  # 1-based
    is_create: bool
    name: str


@dataclass(frozen=True)
class NewestText:
    """The newest CREATE statement of one live function."""

    name: str
    path: str
    line: int
    text: str


class SegmentKind(Enum):
    CODE = "code"
    COMMENT = "comment"
    LITERAL = "literal"
    QUOTED_IDENTIFIER = "quoted identifier"


@dataclass(frozen=True)
class Segment:
    kind: SegmentKind
    text: str


def run_git(arguments: Sequence[str]) -> str:
    """The standard output of `git <arguments>`. Raises ReadFailure with git's message."""
    completed = subprocess.run(["git", *arguments], capture_output=True, text=True, check=False)
    match completed.returncode:
        case 0:
            return completed.stdout
        case code:
            raise ReadFailure(f"git {' '.join(arguments)} exited {code}: {completed.stderr.strip()}")


def chain_order_key(path: str) -> tuple[int, str]:
    """Baseline files first, then migrations; by file name inside each folder."""
    match path.split("/")[1]:
        case "baseline":
            return (0, path)
        case "migrations":
            return (1, path)
        case other:
            raise ReadFailure(f"{path}: not a chain folder ({other})")


def read_definitions() -> list[Definition]:
    """Every CREATE FUNCTION and DROP FUNCTION line of the chain, in chain order, the migration left out."""
    output = run_git(
        [
            "grep",
            "-n",
            "-E",
            r"^(CREATE (OR REPLACE )?FUNCTION|DROP FUNCTION( IF EXISTS)?) [a-z_][a-z0-9_]*",
            "--",
            *CHAIN_DIRECTORIES,
        ]
    )
    definitions: list[Definition] = []
    for raw in output.splitlines():
        match_ = DEFINITION.match(raw)
        if match_ is None:
            raise ReadFailure(f"git grep line not understood: {raw!r}")
        path = match_.group("path")
        if path == MIGRATION_PATH.as_posix() or not path.endswith(".sql"):
            continue
        definitions.append(
            Definition(
                path=path,
                line=int(match_.group("line")),
                is_create=match_.group("verb").startswith("CREATE"),
                name=match_.group("name"),
            )
        )
    definitions.sort(key=lambda item: (chain_order_key(item.path), item.line))
    return definitions


def statement_text(lines: Sequence[str], start: int, path: str) -> str:
    """The CREATE FUNCTION statement at 0-based line `start`: through the line that closes its body."""
    head = "\n".join(lines[start : start + MAX_HEAD_LINES])
    tag_match = DOLLAR_TAG.search(head)
    if tag_match is None:
        raise ReadFailure(f"{path}:{start + 1}: no dollar-quoted body within {MAX_HEAD_LINES} lines")
    tag = tag_match.group(1)
    opened = False
    for offset in range(MAX_STATEMENT_LINES):
        position = start + offset
        if position >= len(lines):
            break
        line = lines[position]
        count = line.count(tag)
        if not opened:
            if count >= 1:
                opened = True
                count -= 1
            else:
                continue
        if count >= 1 and line.rstrip().endswith(";"):
            return "\n".join(lines[start : position + 1])
        if count >= 1:
            raise ReadFailure(f"{path}:{position + 1}: the body closes on a line that does not end the statement")
    raise ReadFailure(f"{path}:{start + 1}: no closing {tag} within {MAX_STATEMENT_LINES} lines")


def newest_texts(definitions: Sequence[Definition]) -> list[NewestText]:
    """The newest CREATE of each live function, in chain order of that CREATE."""
    last: dict[str, Definition] = {}
    for definition in definitions:
        last[definition.name] = definition
    file_lines: dict[str, list[str]] = {}
    texts: list[NewestText] = []
    for definition in sorted(last.values(), key=lambda item: (chain_order_key(item.path), item.line)):
        if not definition.is_create:
            continue
        lines = file_lines.get(definition.path)
        if lines is None:
            try:
                lines = Path(definition.path).read_text(encoding="utf-8").splitlines()
            except OSError as error:
                raise ReadFailure(f"{definition.path}: {error}") from error
            file_lines[definition.path] = lines
        text = statement_text(lines, definition.line - 1, definition.path)
        texts.append(NewestText(definition.name, definition.path, definition.line, text))
    return texts


def segments_of(text: str) -> list[Segment]:
    """Split SQL or PL/pgSQL text into code, `--` comments, quoted literals and quoted identifiers.

    A literal is `'...'` with `''` inside, or `E'...'` with backslash escapes. Dollar-quoted text is
    code: inside a function body it is dynamic SQL, whose names follow the same renames.
    """
    segments: list[Segment] = []
    position = 0
    start = 0
    length = len(text)

    def flush(kind: SegmentKind, end: int) -> None:
        if end > start:
            segments.append(Segment(kind, text[start:end]))

    while position < length:
        character = text[position]
        if text.startswith("--", position):
            flush(SegmentKind.CODE, position)
            end = text.find("\n", position)
            end = length if end < 0 else end
            segments.append(Segment(SegmentKind.COMMENT, text[position:end]))
            position = start = end
            continue
        if character == "'":
            is_escape_string = position > 0 and text[position - 1] in "Ee" and (
                position < 2 or not (text[position - 2].isalnum() or text[position - 2] == "_")
            )
            literal_start = position - 1 if is_escape_string else position
            flush(SegmentKind.CODE, literal_start)
            cursor = position + 1
            while cursor < length:
                match text[cursor]:
                    case "\\" if is_escape_string:
                        cursor += 2
                        continue
                    case "'" if text.startswith("''", cursor):
                        cursor += 2
                        continue
                    case "'":
                        break
                    case _:
                        cursor += 1
            else:
                raise ReadFailure(f"an unclosed literal at offset {position}: {text[position:position + 60]!r}")
            segments.append(Segment(SegmentKind.LITERAL, text[literal_start : cursor + 1]))
            position = start = cursor + 1
            continue
        if character == '"':
            flush(SegmentKind.CODE, position)
            end = text.find('"', position + 1)
            if end < 0:
                raise ReadFailure(f"an unclosed quoted identifier at offset {position}")
            segments.append(Segment(SegmentKind.QUOTED_IDENTIFIER, text[position : end + 1]))
            position = start = end + 1
            continue
        position += 1
    flush(SegmentKind.CODE, length)
    return segments


def token_pattern(tokens: Sequence[str]) -> re.Pattern[str]:
    alternatives = "|".join(re.escape(token) for token in sorted(tokens, key=len, reverse=True))
    return re.compile(TOKEN_BOUNDARY_BEFORE + "(" + alternatives + ")" + TOKEN_BOUNDARY_AFTER)


IDENTIFIER_PATTERN: Final = token_pattern(list(edits.IDENTIFIER_RENAMES))
COMMENT_PATTERN: Final = token_pattern(list(edits.TABLE_RENAMES))
RESIDUE_PATTERN: Final = token_pattern(list(edits.RESIDUE_TOKENS))


def literal_content(literal: str) -> str | None:
    """The text inside a plain `'...'` literal with no quote inside; None for any other literal."""
    if literal.startswith("'") and literal.endswith("'") and "'" not in literal[1:-1]:
        return literal[1:-1]
    return None


def split_head(name: str, text: str) -> tuple[str, str]:
    """The head (through the text before the body's dollar quote) and the body of one statement."""
    tag_match = DOLLAR_TAG.search(text)
    if tag_match is None:
        raise EditFailure(f"{name}: no dollar-quoted body")
    return text[: tag_match.start()], text[tag_match.start() :]


def renamed_head(text: str) -> str:
    """Apply the table renames to the code and comments of a function head."""
    parts: list[str] = []
    for segment in segments_of(text):
        match segment.kind:
            case SegmentKind.CODE | SegmentKind.COMMENT:
                parts.append(COMMENT_PATTERN.sub(lambda m: edits.TABLE_RENAMES[m.group(1)], segment.text))
            case SegmentKind.LITERAL | SegmentKind.QUOTED_IDENTIFIER:
                parts.append(segment.text)
    return "".join(parts)


def renamed(text: str) -> str:
    """Apply the identifier, literal and comment renames of `edits.py` to a function body."""
    parts: list[str] = []
    for segment in segments_of(text):
        match segment.kind:
            case SegmentKind.CODE:
                parts.append(IDENTIFIER_PATTERN.sub(lambda m: edits.IDENTIFIER_RENAMES[m.group(1)], segment.text))
            case SegmentKind.COMMENT:
                parts.append(COMMENT_PATTERN.sub(lambda m: edits.TABLE_RENAMES[m.group(1)], segment.text))
            case SegmentKind.LITERAL:
                content = literal_content(segment.text)
                match content:
                    case str(value) if value in edits.LITERAL_RENAMES:
                        parts.append("'" + edits.LITERAL_RENAMES[value] + "'")
                    case _:
                        parts.append(segment.text)
            case SegmentKind.QUOTED_IDENTIFIER:
                parts.append(segment.text)
    return "".join(parts)


def code_residue(text: str) -> dict[str, int]:
    """How often each residue token occurs in the code segments of `text`."""
    counts: dict[str, int] = {}
    for segment in segments_of(text):
        if segment.kind is SegmentKind.CODE:
            for match_ in RESIDUE_PATTERN.finditer(segment.text):
                counts[match_.group(1)] = counts.get(match_.group(1), 0) + 1
    return counts


def needs_recreation(name: str, text: str) -> bool:
    """Whether the head names a renamed table, or the body code a renamed identifier or literal."""
    head, body = split_head(name, text)
    for segment in segments_of(head):
        match segment.kind:
            case SegmentKind.CODE if COMMENT_PATTERN.search(segment.text) is not None:
                return True
            case _:
                pass
    for segment in segments_of(body):
        match segment.kind:
            case SegmentKind.CODE if IDENTIFIER_PATTERN.search(segment.text) is not None:
                return True
            case SegmentKind.LITERAL if literal_content(segment.text) in edits.LITERAL_RENAMES:
                return True
            case _:
                pass
    return False


def apply_edits(name: str, text: str, function_edits: Sequence[edits.Edit]) -> str:
    """Apply the edits of one function in order; each must occur exactly its count."""
    for edit in function_edits:
        found = text.count(edit.old)
        if found != edit.count:
            raise EditFailure(f"{name}: edit expects {edit.count} of {edit.old!r}, found {found}")
        text = text.replace(edit.old, edit.new)
    return text


def check_residue(name: str, text: str, keeps: Sequence[edits.Keep]) -> None:
    """Every residue token left in code is kept with its exact count."""
    left = code_residue(text)
    kept = {keep.token: keep.count for keep in keeps}
    for token, count in sorted(left.items()):
        if kept.get(token) != count:
            raise EditFailure(f"{name}: {count} code token(s) {token!r} left; keep says {kept.get(token, 0)}")
    for token, count in sorted(kept.items()):
        if left.get(token, 0) != count:
            raise EditFailure(f"{name}: keep says {count} of {token!r}; {left.get(token, 0)} left")


def made_text(source: NewestText) -> str:
    """The re-created statement of one function."""
    text = re.sub(r"^CREATE (?:OR REPLACE )?FUNCTION ", "CREATE OR REPLACE FUNCTION ", source.text, count=1)
    head, body = split_head(source.name, text)
    text = renamed_head(head) + renamed(body)
    function_edits = edits.FUNCTION_EDITS.get(source.name, edits.FunctionEdits())
    text = apply_edits(source.name, text, function_edits.edits)
    check_residue(source.name, split_head(source.name, text)[1], function_edits.keeps)
    return text


def function_section(texts: Sequence[NewestText]) -> tuple[str, list[str]]:
    """The text between the markers and the names of the functions in it, in order."""
    selected = [text for text in texts if needs_recreation(text.name, text.text) or text.name in edits.FUNCTION_EDITS]
    names = {text.name for text in texts}
    unknown = sorted(set(edits.FUNCTION_EDITS) - names)
    if unknown:
        raise EditFailure(f"edits name functions that are not live in the chain: {unknown}")
    blocks: list[str] = []
    names_written: list[str] = []
    for source in selected:
        text = made_text(source)
        if text == re.sub(r"^CREATE FUNCTION ", "CREATE OR REPLACE FUNCTION ", source.text, count=1):
            continue  # the edits restore the newest text: nothing to create again
        blocks.append(f"-- {source.name}: newest text {source.path}:{source.line}\n{text}")
        names_written.append(source.name)
    return "\n\n".join(blocks), names_written


def replace_section(migration: str, section: str) -> str:
    """`migration` with the text between the markers replaced by `section`."""
    begin = migration.find(BEGIN_MARKER + "\n")
    end = migration.find("\n" + END_MARKER)
    if begin < 0 or end < 0 or end < begin:
        raise ReadFailure(f"{MIGRATION_PATH}: the marker lines are missing or out of order")
    head = migration[: begin + len(BEGIN_MARKER) + 1]
    return head + "\n" + section + "\n" + migration[end:]


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="exit 1 when the migration differs")
    parser.add_argument("--list", action="store_true", help="print the re-created function names")
    arguments = parser.parse_args(argv)
    try:
        migration = MIGRATION_PATH.read_text(encoding="utf-8")
        section, names = function_section(newest_texts(read_definitions()))
        updated = replace_section(migration, section)
    except ReadFailure as failure:
        print(f"generate: {failure}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"generate: {MIGRATION_PATH}: {error}", file=sys.stderr)
        return 2
    except EditFailure as failure:
        print(f"generate: {failure}", file=sys.stderr)
        return 3
    if arguments.list:
        print("\n".join(names))
    match arguments.check:
        case True if updated != migration:
            print(f"generate: {MIGRATION_PATH} differs from the script output", file=sys.stderr)
            return 1
        case True:
            print(f"generate: {MIGRATION_PATH} is equal to the script output ({len(names)} functions)")
            return 0
        case False:
            MIGRATION_PATH.write_text(updated, encoding="utf-8")
            print(f"generate: wrote {len(names)} functions into {MIGRATION_PATH}")
            return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
