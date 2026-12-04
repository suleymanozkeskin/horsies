#!/usr/bin/env python3
"""Write the stored-code and stored-key sections of two migrations from the maps of `edits.py`.

Usage (from the repository root):
    python3 tools/run-tables-migration/stored_codes.py            write the sections
    python3 tools/run-tables-migration/stored_codes.py --check    exit 1 when a file differs

The run table migration (`MIGRATION_PATH`) changes the text of the built-in codes of
`edits.CODE_RENAMES`, the one map of these codes, and rewrites the stored codes of the run tables.
The task origin migration (`TASK_ORIGIN_PATH`) rewrites the stored codes of the task tables. The
stored-code section of each, between the two marker lines (`CODE_SECTION`), holds the texts that
need the map:

1. Run table migration only: the custom-code check, the first statement of the migration: a DO
   block that refuses the migration when a stored custom code has the text of a new built-in code.
   Its query sits between the two query marker lines (`QUERY_BEGIN_MARKER`, `QUERY_END_MARKER`);
   `horsies upgrade` reads that query from the migration text and runs it read-only before the
   first pending migration (`core/src/broker/release_line/upgrade/database.rs`).
2. Both: `horsies_stored_code_renames()`: the map as a table of the old and the new text, which the
   rewrite statements of the migration read. Each migration drops it at its end.

Both migrations also change the stored keys and key values of `edits.KEY_RENAMES`, each at its own
places. The stored-key section of each (`KEY_SECTION`) holds the map functions and the rewrite
functions of `stored_keys.py`, and its key drop section (`KEY_DROP_SECTION`) drops them.

Effects: reads the migration files; writes only the migration files (not with `--check`). Exit
status: 0 done or equal; 1 `--check` found a difference; 2 a read failed or a marker is missing;
3 a code text of the map is not a plain upper-case code name, a new text equals an old text, or the
key map breaks a rule of `stored_keys.checked_renames`.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final

sys.path.insert(0, str(Path(__file__).resolve().parent))

import edits  # noqa: E402  (the data module next to this file)
import stored_keys  # noqa: E402  (the SQL text of the stored-key rewrite, next to this file)

DESCRIPTION: Final = "Write the stored-code and stored-key sections of two migrations from the maps of edits.py."
MIGRATION_PATH: Final = Path("core/migrations/1035_run_tables.sql")
TASK_ORIGIN_PATH: Final = Path("core/migrations/1037_task_origin.sql")
SCRIPT_PATH: Final = "tools/run-tables-migration/stored_codes.py"
QUERY_BEGIN_MARKER: Final = "-- BEGIN CUSTOM CODE QUERY"
QUERY_END_MARKER: Final = "-- END CUSTOM CODE QUERY"
# A code text goes into SQL literals and a regular expression unquoted, so it holds these bytes only.
CODE_TEXT: Final = re.compile(r"[A-Z][A-Z0-9]*(_[A-Z0-9]+)*")
# The JSON path of the plain (custom) code of every task result envelope in a document.
ENVELOPE_CODES: Final = 'lax $.** ? (@."__h_task_result__" == true).err.error_code ? (@.type() == "string")'
ERROR_CODE: Final = 'lax $.error_code ? (@.type() == "string")'
RETRY_FOR: Final = 'lax $.retry_policy.retry_for[*] ? (@.type() == "string")'
RERUN_RETRY_FOR: Final = 'lax $.options.retry_policy.retry_for[*] ? (@.type() == "string")'
ARCHIVE_V1_CODES: Final = 'lax $[*][5] ? (@.type() == "string")'
ARCHIVE_V2_CODES: Final = 'lax $[0][*][5] ? (@.type() == "string")'
# The attempt archive versions that the check reads (`ARCHIVE_V1_CODES`, `ARCHIVE_V2_CODES`): the versions of the
# writers. The check reports every history row of another version.
READ_ARCHIVE_VERSIONS: Final = (1, 2)


@dataclass(frozen=True)
class Section:
    """A generated section of the migration, between two marker lines."""

    label: str

    def begin_marker(self) -> str:
        return f"-- BEGIN {self.label} made by {SCRIPT_PATH}"

    def end_marker(self) -> str:
        return f"-- END {self.label} made by {SCRIPT_PATH}"


CODE_SECTION: Final = Section("STORED CODES")
KEY_SECTION: Final = Section("STORED KEYS")
KEY_DROP_SECTION: Final = Section("STORED KEY DROPS")


class CodeSectionForm(Enum):
    """What the stored-code section of a migration holds."""

    CHECK_AND_MAP = "the custom-code check and the map function"
    MAP_ONLY = "the map function"


TARGETS: Final[tuple[tuple[Path, CodeSectionForm], ...]] = (
    (MIGRATION_PATH, CodeSectionForm.CHECK_AND_MAP),
    (TASK_ORIGIN_PATH, CodeSectionForm.MAP_ONLY),
)


class ReadFailure(Exception):
    """The migration file could not be read, or a marker line is missing."""


class MapFailure(Exception):
    """The code map breaks a rule of the section."""


def checked_map(renames: Mapping[str, str]) -> list[tuple[str, str]]:
    """The pairs of `renames` in map order, after the rules of the section.

    Raises MapFailure when a text is not a plain code name (`CODE_TEXT`) or a new text is also an old text.
    """
    for old, new in renames.items():
        for text in (old, new):
            if CODE_TEXT.fullmatch(text) is None:
                raise MapFailure(f"edits.CODE_RENAMES: {text!r} is not a plain upper-case code name")
        if new in renames:
            raise MapFailure(f"edits.CODE_RENAMES: the new text {new!r} is also an old text")
    return list(renames.items())


def new_text_prefixes(pairs: Sequence[tuple[str, str]]) -> list[str]:
    """The distinct first words of the new texts, each with its `_`, in first-seen order."""
    prefixes: list[str] = []
    for _old, new in pairs:
        prefix = new.split("_", 1)[0] + "_"
        if prefix not in prefixes:
            prefixes.append(prefix)
    return prefixes


def text_filter(column: str, prefixes: Sequence[str], indent: str) -> str:
    """A cheap test that the text `column` holds a quoted string that starts with a new-text prefix.

    One test per line; the lines after the first start with `indent`.
    """
    return f"\n{indent}OR ".join(f"strpos({column}, '\"{prefix}') > 0" for prefix in prefixes)


def bytes_filter(column: str, prefixes: Sequence[str], indent: str) -> str:
    """`text_filter` for a bytea `column` of UTF-8 text."""
    return f"\n{indent}OR ".join(f"position('\"{prefix}'::bytea IN {column}) > 0" for prefix in prefixes)


def json_of(text: str) -> str:
    """The jsonb of a JSON text: a \\u0000 escape, which jsonb refuses, is read as U+FFFD first."""
    return f"replace({text}, '\\u0000', '\\ufffd')::jsonb"


def path_query(document: str, path: str, indent: str) -> str:
    """`jsonb_path_query` of the JSON text `document` and `path`, one argument per line under `indent`."""
    return f"jsonb_path_query(\n{indent}    {json_of(document)},\n{indent}    '{path}'\n{indent})"


def custom_code_query(pairs: Sequence[tuple[str, str]]) -> str:
    """The read-only query of the custom-code check, on the table names before the migration.

    One row per place and new text: the place (table.column), the code, a NULL archive version and the number of
    rows that hold the code. One row per attempt archive version other than the versions that the check reads
    (`READ_ARCHIVE_VERSIONS`): the attempt snapshot place, a NULL code, the version and its number of history rows.
    The archive of another version is not text-filtered: its form is not known.
    """
    prefixes = new_text_prefixes(pairs)
    read_versions = ", ".join(str(version) for version in READ_ARCHIVE_VERSIONS)
    built_in_rows = ",\n".join(f"        ('{new}')" for _old, new in pairs)
    lateral = " " * 8  # the indent of a statement inside a lateral subquery
    outer = " " * 4  # the indent of a statement of the held list
    return f"""WITH built_in(code) AS (
    VALUES
{built_in_rows}
),
held(place, row_key, code) AS (
    SELECT p.place, w.id::text, p.code
    FROM horsies_workflows AS w
    CROSS JOIN LATERAL (
        SELECT 'horsies_workflows.result', c #>> '{{}}'
        FROM {path_query("w.result", ENVELOPE_CODES, lateral)} AS c
        WHERE {text_filter("w.result", prefixes, lateral + "   ")}
        UNION ALL
        SELECT 'horsies_workflows.error', c #>> '{{}}'
        FROM {path_query("w.error", ERROR_CODE, lateral)} AS c
        WHERE {text_filter("w.error", prefixes, lateral + "   ")}
    ) AS p(place, code)
    UNION ALL
    SELECT p.place, t.id::text, p.code
    FROM horsies_workflow_tasks AS t
    CROSS JOIN LATERAL (
        SELECT 'horsies_workflow_tasks.result', c #>> '{{}}'
        FROM {path_query("t.result", ENVELOPE_CODES, lateral)} AS c
        WHERE {text_filter("t.result", prefixes, lateral + "   ")}
        UNION ALL
        SELECT 'horsies_workflow_tasks.task_options', c #>> '{{}}'
        FROM {path_query("t.task_options", RETRY_FOR, lateral)} AS c
        WHERE {text_filter("t.task_options", prefixes, lateral + "   ")}
    ) AS p(place, code)
    UNION ALL
    SELECT p.place, t.id::text, p.code
    FROM horsies_tasks AS t
    CROSS JOIN LATERAL (
        SELECT 'horsies_tasks.input', c #>> '{{}}'
        FROM {path_query("t.input", ENVELOPE_CODES, lateral)} AS c
        WHERE {text_filter("t.input", prefixes, lateral + "   ")}
        UNION ALL
        SELECT 'horsies_tasks.task_options', c #>> '{{}}'
        FROM {path_query("t.task_options", RETRY_FOR, lateral)} AS c
        WHERE {text_filter("t.task_options", prefixes, lateral + "   ")}
    ) AS p(place, code)
    UNION ALL
    SELECT 'horsies_task_attempts.error_code', a.task_id::text || ' ' || a.attempt::text, a.error_code
    FROM horsies_task_attempts AS a
    WHERE a.error_code IN (SELECT b.code FROM built_in AS b)
    UNION ALL
    SELECT 'horsies_workflow_phase2_quarantine.result_payload', q.task_id::text, c #>> '{{}}'
    FROM horsies_workflow_phase2_quarantine AS q
    CROSS JOIN LATERAL {path_query("convert_from(q.result_payload, 'UTF8')", ENVELOPE_CODES, outer)} AS c
    WHERE {bytes_filter("q.result_payload", prefixes, outer + "   ")}
    UNION ALL
    SELECT p.place, h.task_id::text, p.code
    FROM horsies_task_history AS h
    CROSS JOIN LATERAL (
        SELECT 'horsies_task_history.error_code', h.error_code
        WHERE h.error_code IN (SELECT b.code FROM built_in AS b)
        UNION ALL
        SELECT 'horsies_task_history.result_payload', c #>> '{{}}'
        FROM {path_query("convert_from(h.result_payload, 'UTF8')", ENVELOPE_CODES, lateral)} AS c
        WHERE {bytes_filter("h.result_payload", prefixes, lateral + "   ")}
        UNION ALL
        SELECT 'horsies_task_history.attempt_snapshot', c #>> '{{}}'
        FROM jsonb_path_query(
            {json_of("convert_from(h.attempt_snapshot, 'UTF8')")},
            CASE h.attempt_archive_version
                WHEN 1 THEN '{ARCHIVE_V1_CODES}'
                WHEN 2 THEN '{ARCHIVE_V2_CODES}'
            END::jsonpath
        ) AS c
        WHERE {bytes_filter("h.attempt_snapshot", prefixes, lateral + "   ")}
        UNION ALL
        SELECT 'horsies_task_history.rerun_input_inline', c #>> '{{}}'
        FROM {path_query("convert_from(h.rerun_input_inline, 'UTF8')", RERUN_RETRY_FOR, lateral)} AS c
        WHERE {bytes_filter("h.rerun_input_inline", prefixes, lateral + "   ")}
    ) AS p(place, code)
)
SELECT found.place, found.code, found.archive_version, found.row_count
FROM (
    SELECT held.place, held.code, NULL::smallint AS archive_version, count(DISTINCT held.row_key) AS row_count
    FROM held
    JOIN built_in USING (code)
    GROUP BY held.place, held.code
    UNION ALL
    SELECT 'horsies_task_history.attempt_snapshot', NULL::text, h.attempt_archive_version, count(*)
    FROM horsies_task_history AS h
    WHERE h.attempt_archive_version NOT IN ({read_versions})
    GROUP BY h.attempt_archive_version
) AS found
ORDER BY found.place COLLATE "C", found.code COLLATE "C", found.archive_version"""


def map_function_text(pairs: Sequence[tuple[str, str]]) -> str:
    """`horsies_stored_code_renames()`: one row per pair, the old and the new text."""
    map_rows = ",\n".join(f"        ('{old}', '{new}')" for old, new in pairs)
    return f"""\
-- horsies_stored_code_renames(): the built-in codes whose text this migration changes, with the old and the new
-- text. The rewrite statements below read it; the migration drops it at its end.
CREATE FUNCTION horsies_stored_code_renames() RETURNS TABLE(old_code text, new_code text)
    LANGUAGE sql IMMUTABLE
AS $$
    VALUES
{map_rows}
$$;"""


def custom_code_check_text(pairs: Sequence[tuple[str, str]]) -> str:
    """The DO block of the custom-code check, with the query between the two query marker lines."""
    return f"""\
-- The custom-code check, the first step of this migration. A custom code is any text that is not a built-in or a
-- reserved code. A stored custom code whose text is the new text of a renamed built-in code would read as that
-- built-in code after this migration. The check reads each code at its place, never by a text search: the plain
-- error_code of each task result envelope and of each run error, the flat code columns, each retry_for element,
-- and the code of each attempt of an attempt archive (versions 1 and 2, the versions of the writers). It also finds
-- each attempt archive of another version, which it cannot read. On a finding it raises 23514 with each code or
-- archive version, its place and its row count, and nothing of this migration is written.
-- `horsies upgrade` runs the same query read-only before the first pending migration; it reads the query between
-- the two query marker lines.
DO $custom_code_check$
DECLARE
    v_held text;
BEGIN
    SELECT string_agg(
        CASE
            WHEN held.code IS NULL THEN format(
                'attempt archive version %s, which the check does not read, in %s (%s rows)',
                held.archive_version, held.place, held.row_count
            )
            ELSE format('%s in %s (%s rows)', held.code, held.place, held.row_count)
        END,
        '; '
        ORDER BY held.place COLLATE "C", held.code COLLATE "C", held.archive_version
    )
    INTO v_held
    FROM (
{QUERY_BEGIN_MARKER}
{custom_code_query(pairs)}
{QUERY_END_MARKER}
    ) AS held;
    IF v_held IS NOT NULL THEN
        RAISE EXCEPTION 'custom error codes have the text of a built-in code of this release, or the check cannot read their place: %',
            v_held
            USING ERRCODE = 'check_violation';
    END IF;
END
$custom_code_check$;"""


def section_text(form: CodeSectionForm, pairs: Sequence[tuple[str, str]]) -> str:
    """The stored-code section of the form `form`."""
    match form:
        case CodeSectionForm.CHECK_AND_MAP:
            return custom_code_check_text(pairs) + "\n\n" + map_function_text(pairs)
        case CodeSectionForm.MAP_ONLY:
            return map_function_text(pairs)


def replace_section(path: Path, migration: str, section: Section, text: str) -> str:
    """`migration` (the text of `path`) with the text between the markers of `section` replaced by `text`."""
    begin = migration.find(section.begin_marker() + "\n")
    end = migration.find("\n" + section.end_marker())
    if begin < 0 or end < 0 or end < begin:
        raise ReadFailure(f"{path}: the {section.label} marker lines are missing or out of order")
    head = migration[: begin + len(section.begin_marker()) + 1]
    return head + text + migration[end:]


def updated_migration(
    path: Path,
    migration: str,
    form: CodeSectionForm,
    pairs: Sequence[tuple[str, str]],
    key_section: str,
) -> str:
    """`migration` (the text of `path`) with each generated section made again. Raises ReadFailure."""
    updated = replace_section(path, migration, CODE_SECTION, section_text(form, pairs))
    updated = replace_section(path, updated, KEY_SECTION, key_section)
    return replace_section(path, updated, KEY_DROP_SECTION, stored_keys.drop_statements())


def write_target(
    path: Path,
    form: CodeSectionForm,
    pairs: Sequence[tuple[str, str]],
    key_section: str,
    check: bool,
) -> int:
    """Write (or with `check`, compare) the sections of one migration; the exit status of this target."""
    try:
        migration = path.read_text(encoding="utf-8")
        updated = updated_migration(path, migration, form, pairs, key_section)
    except ReadFailure as failure:
        print(f"stored_codes: {failure}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"stored_codes: {path}: {error}", file=sys.stderr)
        return 2
    match check:
        case True if updated != migration:
            print(f"stored_codes: {path} differs from the script output", file=sys.stderr)
            return 1
        case True:
            print(
                f"stored_codes: {path} is equal to the script output "
                f"({len(pairs)} codes, {len(edits.KEY_RENAMES.keys)} keys)"
            )
            return 0
        case False:
            try:
                path.write_text(updated, encoding="utf-8")
            except OSError as error:
                print(f"stored_codes: {path}: {error}", file=sys.stderr)
                return 2
            print(f"stored_codes: wrote {len(pairs)} codes and {len(edits.KEY_RENAMES.keys)} keys into {path}")
            return 0


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument("--check", action="store_true", help="exit 1 when a migration differs")
    check: bool = parser.parse_args(argv).check
    try:
        pairs = checked_map(edits.CODE_RENAMES)
        key_section = stored_keys.section_text(edits.KEY_RENAMES)
    except (MapFailure, stored_keys.MapFailure) as failure:
        print(f"stored_codes: {failure}", file=sys.stderr)
        return 3
    statuses = [write_target(path, form, pairs, key_section, check) for path, form in TARGETS]
    return max(statuses)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
