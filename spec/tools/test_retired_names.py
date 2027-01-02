"""Tests of `retired_names.py`: `python3 -I spec/tools/test_retired_names.py`. Exit 0: each case holds."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import retired_names  # noqa: E402

TABLE = """
[retired."0.10.0"]
stored_value_limit_bytes = "stored_value_limit"
"OutputLimit.at_most" = "OutputLimit.at_most_bytes"
[removed."0.10.0"]
ErrorCatalog = "Derive removed."
[[exception]]
paths = ["docs/old", "one.md"]
names = ["stored_value_limit_bytes"]
reason = "a test"
"""


def table_of(text: str) -> retired_names.Table:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "table.toml"
        _ = path.write_text(text, encoding="utf-8")
        return retired_names.load(path)


def names_found(text: str) -> list[tuple[int, str]]:
    pattern = retired_names.pattern_of(table_of(TABLE).all_names)
    return [(place.line, place.name) for place in retired_names.places_in(pattern, "a.py", text)]


def an_old_name_is_found_in_code_and_in_text_with_its_line() -> bool:
    return names_found("x: stored_value_limit_bytes\n\n`OutputLimit.at_most` and ErrorCatalog") == [
        (1, "stored_value_limit_bytes"), (3, "OutputLimit.at_most"), (3, "ErrorCatalog"),
    ]


def a_longer_word_is_not_the_old_name() -> bool:
    return names_found("my_stored_value_limit_bytes OutputLimit.at_most_bytes ErrorCatalogHelper") == []


def a_retired_or_removed_name_fails_check_places() -> bool:
    table = table_of(TABLE)
    places = [
        retired_names.Place("clients/python/perennial/app.py", 4, "stored_value_limit_bytes"),
        retired_names.Place("clients/rust/perennial/src/lib.rs", 9, "ErrorCatalog"),
    ]
    lines, count, unused = retired_names.check_places(table, places)
    return (
        count == 2
        and len(unused) == 1
        and "write stored_value_limit" in lines[0]
        and "removed (Derive removed.)" in lines[1]
    )


def an_exception_holds_for_its_paths_and_names_only() -> bool:
    entry = table_of(TABLE).exceptions[0]
    allowed = [entry.excuses(path, "stored_value_limit_bytes") for path in ("docs/old/a.md", "one.md", "docs/older.md")]
    return allowed == [True, True, False] and not entry.excuses("one.md", "OutputLimit.at_most")


def a_name_that_two_changes_retire_is_a_fault() -> bool:
    try:
        _ = table_of('[retired.1]\nA = "B"\n[removed.2]\nA = "gone"\n')
    except ValueError as error:
        return str(error) == "A is retired by 1 and by 2"
    return False


def no_new_name_of_the_table_is_retired_itself() -> bool:
    table = retired_names.load()
    return not set(table.new_of.values()) & set(table.all_names)


CASES = (
    an_old_name_is_found_in_code_and_in_text_with_its_line,
    a_longer_word_is_not_the_old_name,
    a_retired_or_removed_name_fails_check_places,
    an_exception_holds_for_its_paths_and_names_only,
    a_name_that_two_changes_retire_is_a_fault,
    no_new_name_of_the_table_is_retired_itself,
)


def main() -> int:
    failed = [case.__name__ for case in CASES if not case()]
    for case in CASES:
        print(f"{'FAIL' if case.__name__ in failed else 'ok  '} {case.__name__}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
