#!/usr/bin/env python3
"""Write the generated sections of the run table migrations from the newest texts of the chain.

Usage (from the repository root):
    python3 tools/run-tables-migration/generate.py                      write every section
    python3 tools/run-tables-migration/generate.py --check              exit 1 when a file differs
    python3 tools/run-tables-migration/generate.py --migration 1036     only this migration

Each target migration (`TARGETS`, in chain order) holds one generated section between two marker
lines. Its data module names its renames:
- `1035_run_tables.sql` (`edits.py`): the workflow tables and their columns take their run names,
  the run states and `is_subworkflow` change. Every SQL function whose body names a renamed table or
  column, or reads a changed run state or node kind, is created again under its own name.
- `1036_run_function_names.sql` (`function_names.py`): the SQL functions, their row type and the
  notify channels take their run names, and the lineage value `FIRST_RUN` is `ORIGINAL`. The section
  renames the type and each function (`ALTER ... RENAME`: the object id stays, so triggers keep their
  function), then creates again every renamed function and every function whose text names a renamed
  function, type, channel or value.
- `1037_task_origin.sql` (`task_origin.py`): the boolean `is_workflow_task` is the text
  `task_origin`, the history column `workflow_id` is `run_id`, four terminalization kinds take
  their run names, and the value `WORKFLOW_TASK` is `NOT_A_PLAIN_TASK`. Each test of the boolean
  names the origin that it means (`FUNCTION_EDITS`). The functions whose parameters or result
  columns change are dropped by hand-written lines before the section.

This script makes each text from the newest text of the function in the chain before the target,
so the reviewer reads one diff per function against its newest text:

1. Find every `CREATE FUNCTION`, `DROP FUNCTION` and `ALTER FUNCTION <name> RENAME TO <name>;` line
   of `core/baseline/*.sql` and `core/migrations/*.sql` with `git grep` (tracked files of the
   working tree). The target and every later file are left out, so a rerun reads the same chain.
   A function whose last line in chain order is a CREATE is live; that CREATE is its newest text.
   A rename ends the old name; a CREATE of the new name must follow it.
2. Check the object renames of the target against the live functions: each renamed function is
   live, no new name is live, and every live function whose name holds a rename word is renamed or
   kept by name.
3. Select each live function whose head names a renamed object, whose body code holds a renamed
   name, or whose literals hold a renamed literal or name; or that the data module names
   (`FUNCTION_EDITS`).
4. Make the new text: `CREATE OR REPLACE FUNCTION`. The head (the text before the body's dollar
   quote: name, parameters, result columns, options) and the comments take the head renames, so
   the parameter and result names of each function stay as they are. The body takes the identifier
   renames in code, the literal renames on whole quoted literals, the literal token renames on
   names inside other literals, and the JSON key renames on each key that a literal writes
   (`"<key>":`). Then the edits of `FUNCTION_EDITS` apply, each an exact text with the number of
   times it occurs.
5. Check the result: no code token of the residue list is left in the body unless `FUNCTION_EDITS`
   keeps it with a count (`keep`), no literal holds a literal residue token or writes a JSON key of
   the JSON key renames by its old text, and every edit applied its count.
6. Write the object renames, then the functions in chain order of their newest text, between the
   two marker lines of the target.

Effects: reads the chain through `git grep` and the working tree; writes only the target files (not
with `--check`). A target reads the earlier targets as they are in the working tree, so the targets
are written in chain order. Exit status: 0 done or equal; 1 `--check` found a difference; 2 a read
failed or a marker is missing; 3 an edit, a keep, a rename or the residue check failed (each message
names the function and the text).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final

sys.path.insert(0, str(Path(__file__).resolve().parent))

import edits  # noqa: E402  (the data module of the run tables, next to this file)
import function_names  # noqa: E402  (the data module of the function names, next to this file)
import task_origin  # noqa: E402  (the data module of the task origin, next to this file)

DESCRIPTION: Final = "Write the generated sections of the run table migrations from the newest texts of the chain."
CHAIN_DIRECTORIES: Final = ("core/baseline", "core/migrations")
SCRIPT_PATH: Final = "tools/run-tables-migration/generate.py"
MAX_STATEMENT_LINES: Final = 2000  # bound of one CREATE FUNCTION statement
MAX_HEAD_LINES: Final = 200  # bound of the lines before the body opens
CHAIN_LINE_PATTERN: Final = (
    r"^(CREATE (OR REPLACE )?FUNCTION|DROP FUNCTION( IF EXISTS)?) [a-z_][a-z0-9_]*"
    r"|^ALTER FUNCTION [a-z_][a-z0-9_]* RENAME TO [a-z_][a-z0-9_]*;"
)
DEFINITION: Final = re.compile(
    r"^(?P<path>[^:]+):(?P<line>[0-9]+):(?:"
    r"(?P<verb>CREATE (?:OR REPLACE )?FUNCTION|DROP FUNCTION(?: IF EXISTS)?) (?P<name>[a-z_][a-z0-9_]*)"
    r"|ALTER FUNCTION (?P<old>[a-z_][a-z0-9_]*) RENAME TO (?P<new>[a-z_][a-z0-9_]*);)"
)
DOLLAR_TAG: Final = re.compile(r"\bAS (\$[a-z_]*\$)")
TOKEN_BOUNDARY_BEFORE: Final = r"(?<![A-Za-z0-9_$])"
TOKEN_BOUNDARY_AFTER: Final = r"(?![A-Za-z0-9_])"
NEVER: Final = re.compile(r"(?!)")  # the pattern of an empty token list


class ReadFailure(Exception):
    """git or a file read failed, or the migration has no markers."""


class EditFailure(Exception):
    """An edit, a keep, a rename or the residue check did not hold."""


@dataclass(frozen=True)
class Created:
    """A CREATE FUNCTION line of the chain."""

    path: str
    line: int  # 1-based
    name: str


@dataclass(frozen=True)
class Dropped:
    """A DROP FUNCTION line of the chain."""

    path: str
    line: int  # 1-based
    name: str


@dataclass(frozen=True)
class Renamed:
    """An `ALTER FUNCTION <name> RENAME TO <new_name>;` line of the chain."""

    path: str
    line: int  # 1-based
    name: str
    new_name: str


Definition = Created | Dropped | Renamed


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


@dataclass(frozen=True)
class Renames:
    """The text renames of one target.

    head: the tokens of the head code and of every comment. identifiers: the tokens of the body code.
    literals: whole plain quoted literals. literal_tokens: tokens inside the other literals.
    json_keys: the JSON keys that a literal writes (`"<key>":`), in the other literals; no re-created
    literal writes an old key. residue: code tokens that no re-created body may hold unless kept.
    literal_residue: tokens that no literal of a re-created body may hold.
    """

    head: Mapping[str, str]
    identifiers: Mapping[str, str]
    literals: Mapping[str, str]
    literal_tokens: Mapping[str, str]
    json_keys: Mapping[str, str]
    residue: tuple[str, ...]
    literal_residue: tuple[str, ...]
    function_edits: Mapping[str, edits.FunctionEdits]


@dataclass(frozen=True)
class ObjectRenames:
    """The `ALTER ... RENAME` statements of one target, with the rule that checks them.

    A live function whose name holds a word of `rename_words` is in `functions` or in `kept_functions`.
    """

    functions: Mapping[str, str]
    types: Mapping[str, str]
    rename_words: frozenset[str]
    kept_functions: frozenset[str]


@dataclass(frozen=True)
class Target:
    """One migration with a generated section."""

    key: str
    migration: Path
    section_label: str
    renames: Renames
    objects: ObjectRenames

    def begin_marker(self) -> str:
        return f"-- BEGIN {self.section_label} made by {SCRIPT_PATH}"

    def end_marker(self) -> str:
        return f"-- END {self.section_label} made by {SCRIPT_PATH}"


NO_OBJECT_RENAMES: Final = ObjectRenames(functions={}, types={}, rename_words=frozenset(), kept_functions=frozenset())

FUNCTION_NAME_RENAMES: Final[dict[str, str]] = {
    **function_names.FUNCTION_RENAMES,
    **function_names.TYPE_RENAMES,
}

TARGETS: Final[tuple[Target, ...]] = (
    Target(
        key="1035",
        migration=Path("core/migrations/1035_run_tables.sql"),
        section_label="FUNCTIONS",
        renames=Renames(
            head=edits.TABLE_RENAMES,
            identifiers=edits.IDENTIFIER_RENAMES,
            literals=edits.LITERAL_RENAMES,
            literal_tokens={},
            # A stored key that a function writes takes its run name (the key rewrite of the migration).
            json_keys=edits.KEY_RENAMES.keys,
            residue=edits.RESIDUE_TOKENS,
            literal_residue=(),
            function_edits=edits.FUNCTION_EDITS,
        ),
        objects=NO_OBJECT_RENAMES,
    ),
    Target(
        key="1036",
        migration=Path("core/migrations/1036_run_function_names.sql"),
        section_label="RENAMES AND FUNCTIONS",
        renames=Renames(
            head={**FUNCTION_NAME_RENAMES, **function_names.CHANNEL_RENAMES, **function_names.VALUE_RENAMES},
            identifiers=FUNCTION_NAME_RENAMES,
            # A whole literal that names a function is the label of that function (the release line fence).
            literals={
                **function_names.FUNCTION_RENAMES,
                **function_names.CHANNEL_RENAMES,
                **function_names.VALUE_RENAMES,
            },
            # A function name inside a message names the function that raises it.
            literal_tokens=function_names.FUNCTION_RENAMES,
            json_keys={},
            residue=tuple(FUNCTION_NAME_RENAMES),
            literal_residue=(
                *function_names.FUNCTION_RENAMES,
                *function_names.CHANNEL_RENAMES,
                *function_names.VALUE_RENAMES,
            ),
            function_edits={},
        ),
        objects=ObjectRenames(
            functions=function_names.FUNCTION_RENAMES,
            types=function_names.TYPE_RENAMES,
            rename_words=function_names.RENAME_WORDS,
            kept_functions=function_names.KEPT_FUNCTION_NAMES,
        ),
    ),
    Target(
        key="1037",
        migration=Path("core/migrations/1037_task_origin.sql"),
        section_label="FUNCTIONS",
        renames=Renames(
            # Comments name the kinds and the value as the code does.
            head={**task_origin.KIND_RENAMES, **task_origin.VALUE_RENAMES},
            identifiers={},
            literals={**task_origin.KIND_RENAMES, **task_origin.VALUE_RENAMES},
            literal_tokens={},
            # The newest texts write the new stored keys (1035); no key changes here.
            json_keys={},
            residue=(task_origin.OLD_COLUMN,),
            literal_residue=(*task_origin.KIND_RENAMES, *task_origin.VALUE_RENAMES, task_origin.OLD_COLUMN),
            function_edits=task_origin.FUNCTION_EDITS,
        ),
        objects=NO_OBJECT_RENAMES,
    ),
)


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


def definition_of(raw: str) -> Definition:
    """The definition of one `git grep -n` line."""
    match_ = DEFINITION.match(raw)
    if match_ is None:
        raise ReadFailure(f"git grep line not understood: {raw!r}")
    path = match_.group("path")
    line = int(match_.group("line"))
    verb: str | None = match_.group("verb")
    match verb:
        case str() if verb.startswith("CREATE"):
            return Created(path=path, line=line, name=match_.group("name"))
        case str():
            return Dropped(path=path, line=line, name=match_.group("name"))
        case None:
            return Renamed(path=path, line=line, name=match_.group("old"), new_name=match_.group("new"))


def read_definitions(target: Target) -> list[Definition]:
    """Every function line of the chain before `target`, in chain order."""
    output = run_git(["grep", "-n", "-E", CHAIN_LINE_PATTERN, "--", *CHAIN_DIRECTORIES])
    limit = chain_order_key(target.migration.as_posix())
    definitions: list[Definition] = []
    for raw in output.splitlines():
        definition = definition_of(raw)
        if not definition.path.endswith(".sql") or chain_order_key(definition.path) >= limit:
            continue
        definitions.append(definition)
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


def check_renames_are_created(definitions: Sequence[Definition]) -> None:
    """Every rename line of the chain is followed by a CREATE of its new name."""
    for position, definition in enumerate(definitions):
        match definition:
            case Renamed(path=path, line=line, name=old, new_name=new):
                if not any(
                    isinstance(later, Created) and later.name == new for later in definitions[position + 1 :]
                ):
                    raise ReadFailure(f"{path}:{line}: {old} is renamed to {new}, and no later CREATE of {new} follows")
            case Created() | Dropped():
                pass


def newest_texts(definitions: Sequence[Definition]) -> list[NewestText]:
    """The newest CREATE of each live function, in chain order of that CREATE."""
    check_renames_are_created(definitions)
    last: dict[str, Definition] = {}
    for definition in definitions:
        last[definition.name] = definition
    file_lines: dict[str, list[str]] = {}
    texts: list[NewestText] = []
    for definition in sorted(last.values(), key=lambda item: (chain_order_key(item.path), item.line)):
        match definition:
            case Created(path=path, line=line, name=name):
                lines = file_lines.get(path)
                if lines is None:
                    try:
                        lines = Path(path).read_text(encoding="utf-8").splitlines()
                    except OSError as error:
                        raise ReadFailure(f"{path}: {error}") from error
                    file_lines[path] = lines
                texts.append(NewestText(name, path, line, statement_text(lines, line - 1, path)))
            case Dropped() | Renamed():
                pass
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
    if not tokens:
        return NEVER
    alternatives = "|".join(re.escape(token) for token in sorted(tokens, key=len, reverse=True))
    return re.compile(TOKEN_BOUNDARY_BEFORE + "(" + alternatives + ")" + TOKEN_BOUNDARY_AFTER)


def json_key_pattern(keys: Sequence[str]) -> re.Pattern[str]:
    """A JSON key that a literal writes: one of `keys` in double quotes, then the colon."""
    if not keys:
        return NEVER
    return re.compile('"(' + "|".join(re.escape(key) for key in sorted(keys, key=len, reverse=True)) + ')":')


@dataclass(frozen=True)
class Patterns:
    """The compiled token patterns of one target."""

    head: re.Pattern[str]
    identifiers: re.Pattern[str]
    literal_tokens: re.Pattern[str]
    json_keys: re.Pattern[str]
    residue: re.Pattern[str]
    literal_residue: re.Pattern[str]


def patterns_of(renames: Renames) -> Patterns:
    return Patterns(
        head=token_pattern(list(renames.head)),
        identifiers=token_pattern(list(renames.identifiers)),
        literal_tokens=token_pattern(list(renames.literal_tokens)),
        json_keys=json_key_pattern(list(renames.json_keys)),
        residue=token_pattern(list(renames.residue)),
        literal_residue=token_pattern(list(renames.literal_residue)),
    )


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


def replaced(pattern: re.Pattern[str], mapping: Mapping[str, str], text: str) -> str:
    return pattern.sub(lambda m: mapping[m.group(1)], text)


def renamed_head(renames: Renames, patterns: Patterns, text: str) -> str:
    """Apply the head renames to the code and comments of a function head."""
    parts: list[str] = []
    for segment in segments_of(text):
        match segment.kind:
            case SegmentKind.CODE | SegmentKind.COMMENT:
                parts.append(replaced(patterns.head, renames.head, segment.text))
            case SegmentKind.LITERAL | SegmentKind.QUOTED_IDENTIFIER:
                parts.append(segment.text)
    return "".join(parts)


def renamed_literal(renames: Renames, patterns: Patterns, literal: str) -> str:
    """A whole literal rename, else the literal token renames and the JSON key renames inside it."""
    match literal_content(literal):
        case str(value) if value in renames.literals:
            return "'" + renames.literals[value] + "'"
        case _:
            tokens_renamed = replaced(patterns.literal_tokens, renames.literal_tokens, literal)
            return patterns.json_keys.sub(lambda m: '"' + renames.json_keys[m.group(1)] + '":', tokens_renamed)


def renamed(renames: Renames, patterns: Patterns, text: str) -> str:
    """Apply the identifier, literal and comment renames of `renames` to a function body."""
    parts: list[str] = []
    for segment in segments_of(text):
        match segment.kind:
            case SegmentKind.CODE:
                parts.append(replaced(patterns.identifiers, renames.identifiers, segment.text))
            case SegmentKind.COMMENT:
                parts.append(replaced(patterns.head, renames.head, segment.text))
            case SegmentKind.LITERAL:
                parts.append(renamed_literal(renames, patterns, segment.text))
            case SegmentKind.QUOTED_IDENTIFIER:
                parts.append(segment.text)
    return "".join(parts)


def residue_counts(text: str, kind: SegmentKind, pattern: re.Pattern[str]) -> dict[str, int]:
    """How often each token of `pattern` occurs in the segments of `kind` of `text`."""
    counts: dict[str, int] = {}
    for segment in segments_of(text):
        if segment.kind is kind:
            for match_ in pattern.finditer(segment.text):
                counts[match_.group(1)] = counts.get(match_.group(1), 0) + 1
    return counts


def needs_recreation(renames: Renames, patterns: Patterns, name: str, text: str) -> bool:
    """Whether the head names a renamed object, or the body a renamed identifier, literal or literal token."""
    head, body = split_head(name, text)
    for segment in segments_of(head):
        match segment.kind:
            case SegmentKind.CODE if patterns.head.search(segment.text) is not None:
                return True
            case _:
                pass
    for segment in segments_of(body):
        match segment.kind:
            case SegmentKind.CODE if patterns.identifiers.search(segment.text) is not None:
                return True
            case SegmentKind.LITERAL if literal_content(segment.text) in renames.literals:
                return True
            case SegmentKind.LITERAL if patterns.literal_tokens.search(segment.text) is not None:
                return True
            case SegmentKind.LITERAL if patterns.json_keys.search(segment.text) is not None:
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


def check_residue(patterns: Patterns, name: str, text: str, keeps: Sequence[edits.Keep]) -> None:
    """Every residue token left in code is kept with its exact count; no literal holds a literal residue token or
    writes an old JSON key."""
    left = residue_counts(text, SegmentKind.CODE, patterns.residue)
    kept = {keep.token: keep.count for keep in keeps}
    for token, count in sorted(left.items()):
        if kept.get(token) != count:
            raise EditFailure(f"{name}: {count} code token(s) {token!r} left; keep says {kept.get(token, 0)}")
    for token, count in sorted(kept.items()):
        if left.get(token, 0) != count:
            raise EditFailure(f"{name}: keep says {count} of {token!r}; {left.get(token, 0)} left")
    for token, count in sorted(residue_counts(text, SegmentKind.LITERAL, patterns.literal_residue).items()):
        raise EditFailure(f"{name}: {count} literal token(s) {token!r} left")
    for token, count in sorted(residue_counts(text, SegmentKind.LITERAL, patterns.json_keys).items()):
        raise EditFailure(f"{name}: {count} literal(s) write the old JSON key {token!r}")


def made_text(target: Target, patterns: Patterns, source: NewestText) -> str:
    """The re-created statement of one function."""
    text = re.sub(r"^CREATE (?:OR REPLACE )?FUNCTION ", "CREATE OR REPLACE FUNCTION ", source.text, count=1)
    head, body = split_head(source.name, text)
    text = renamed_head(target.renames, patterns, head) + renamed(target.renames, patterns, body)
    function_edits = target.renames.function_edits.get(source.name, edits.FunctionEdits())
    text = apply_edits(source.name, text, function_edits.edits)
    check_residue(patterns, source.name, split_head(source.name, text)[1], function_edits.keeps)
    return text


def name_words(name: str) -> frozenset[str]:
    return frozenset(name.split("_"))


def object_renames_section(objects: ObjectRenames, live: frozenset[str]) -> str:
    """The `ALTER ... RENAME` statements of the target, checked against the live functions."""
    stale = sorted(set(objects.functions) - live) + sorted(objects.kept_functions - live)
    if stale:
        raise EditFailure(f"renames or keeps functions that are not live in the chain: {stale}")
    taken = sorted(set(objects.functions.values()) & live)
    if taken:
        raise EditFailure(f"new function names that are live in the chain already: {taken}")
    unlisted = sorted(
        name
        for name in live
        if name_words(name) & objects.rename_words
        and name not in objects.functions
        and name not in objects.kept_functions
    )
    if unlisted:
        raise EditFailure(f"live functions whose name holds a rename word, neither renamed nor kept: {unlisted}")
    statements = [f"ALTER TYPE {old} RENAME TO {new};" for old, new in sorted(objects.types.items())]
    statements += [f"ALTER FUNCTION {old} RENAME TO {new};" for old, new in sorted(objects.functions.items())]
    return "\n".join(statements)


def generated_section(target: Target, texts: Sequence[NewestText]) -> tuple[str, list[str]]:
    """The text between the markers of `target` and the names of the functions in it, in order."""
    patterns = patterns_of(target.renames)
    live = frozenset(text.name for text in texts)
    unknown = sorted(set(target.renames.function_edits) - live)
    if unknown:
        raise EditFailure(f"edits name functions that are not live in the chain: {unknown}")
    renames = object_renames_section(target.objects, live)
    selected = [
        text
        for text in texts
        if needs_recreation(target.renames, patterns, text.name, text.text) or text.name in target.renames.function_edits
    ]
    blocks: list[str] = [renames] if renames else []
    names_written: list[str] = []
    for source in selected:
        text = made_text(target, patterns, source)
        if text == re.sub(r"^CREATE FUNCTION ", "CREATE OR REPLACE FUNCTION ", source.text, count=1):
            continue  # the edits restore the newest text: nothing to create again
        blocks.append(f"-- {source.name}: newest text {source.path}:{source.line}\n{text}")
        names_written.append(source.name)
    return "\n\n".join(blocks), names_written


def replace_section(target: Target, migration: str, section: str) -> str:
    """`migration` with the text between the markers of `target` replaced by `section`."""
    begin = migration.find(target.begin_marker() + "\n")
    end = migration.find("\n" + target.end_marker())
    if begin < 0 or end < 0 or end < begin:
        raise ReadFailure(f"{target.migration}: the marker lines are missing or out of order")
    head = migration[: begin + len(target.begin_marker()) + 1]
    return head + "\n" + section + "\n" + migration[end:]


@dataclass(frozen=True)
class TargetResult:
    target: Target
    current: str
    updated: str
    names: list[str]


def run_target(target: Target) -> TargetResult:
    """Read the chain before `target` and make its file text. Raises ReadFailure, EditFailure, OSError."""
    current = target.migration.read_text(encoding="utf-8")
    section, names = generated_section(target, newest_texts(read_definitions(target)))
    return TargetResult(target, current, replace_section(target, current, section), names)


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument("--check", action="store_true", help="exit 1 when a migration differs")
    parser.add_argument("--list", action="store_true", help="print the re-created function names")
    parser.add_argument(
        "--migration",
        choices=[target.key for target in TARGETS],
        action="append",
        help="only this migration (repeatable); default: every target, in chain order",
    )
    arguments = parser.parse_args(argv)
    check: bool = arguments.check
    chosen = [target for target in TARGETS if arguments.migration is None or target.key in arguments.migration]
    differs = False
    for target in chosen:
        try:
            result = run_target(target)
        except ReadFailure as failure:
            print(f"generate: {failure}", file=sys.stderr)
            return 2
        except OSError as error:
            print(f"generate: {target.migration}: {error}", file=sys.stderr)
            return 2
        except EditFailure as failure:
            print(f"generate: {target.migration}: {failure}", file=sys.stderr)
            return 3
        if arguments.list:
            print("\n".join(result.names))
        match check:
            case True if result.updated != result.current:
                print(f"generate: {target.migration} differs from the script output", file=sys.stderr)
                differs = True
            case True:
                print(f"generate: {target.migration} is equal to the script output ({len(result.names)} functions)")
            case False:
                target.migration.write_text(result.updated, encoding="utf-8")
                print(f"generate: wrote {len(result.names)} functions into {target.migration}")
    return 1 if differs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
