"""Refuses a retired public name in the shipped surface (`model/retired-names.toml`).

Usage: python3 -I spec/tools/retired_names.py [--names]
It reads the files that git tracks in `SHIPPED`, and finds each retired name as a whole word. `--names` prints one line for
each name and file, with the count, in place of one line for each place.
Exit 0: no place holds one. Exit 1: a place holds one, a row names a new name that no specification has, or an exception
excuses nothing (each is listed).
"""

from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

API_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = API_DIR.parent
TABLE = API_DIR / "model" / "retired-names.toml"
# What a user of horsies reads or installs. Not here: the tests, which name an old form to prove that it is refused, and the
# core, which has names of its own.
SHIPPED = (
    "README.md", "clients/python/README.md", "clients/python/horsies", "clients/python/examples",
    "clients/typescript/README.md", "clients/typescript/horsies", "clients/typescript/eslint-plugin/src",
    "clients/typescript/eslint-plugin/README.md", "clients/typescript/examples", "clients/rust/horsies/README.md",
    "clients/rust/horsies/src", "clients/rust/horsies/.agents", "clients/rust/examples", "spec/capability-table.md", "spec/model",
    "spec/programs", "spec/python", "spec/rust", "spec/typescript", "website/src/content", "website/public", "webui/src",
)
SUFFIXES = frozenset({
    ".py", ".pyi", ".ts", ".tsx", ".mts", ".js", ".rs", ".md", ".mdx", ".toml", ".json", ".txt", ".css", ".html",
})
SPECIFICATIONS = ("spec/python/horsies", "spec/typescript", "spec/rust/horsies/src")
WORD = re.compile(r"\w+")


@dataclass(frozen=True)
class AllowedPlaces:
    """Files that may hold retired names. `names` empty: every name."""

    paths: tuple[str, ...]
    names: frozenset[str]
    reason: str

    def excuses(self, path: str, name: str) -> bool:
        inside = any(path == own or path.startswith(own.rstrip("/") + "/") for own in self.paths)
        return inside and (not self.names or name in self.names)


@dataclass(frozen=True)
class Table:
    """`new_of`: the new name of each retired name. `change_of`: the pull request or the commit that retired it."""

    new_of: dict[str, str]
    change_of: dict[str, str]
    exceptions: tuple[AllowedPlaces, ...]


@dataclass(frozen=True)
class Place:
    path: str
    line: int
    name: str


def load(path: Path = TABLE) -> Table:
    """The table. Raises `ValueError` when two changes retire one name."""
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    new_of: dict[str, str] = {}
    change_of: dict[str, str] = {}
    for change, rows in data["retired"].items():
        for old, new in rows.items():
            if old in new_of:
                raise ValueError(f"{old} is retired by {change_of[old]} and by {change}")
            new_of[old], change_of[old] = new, change
    exceptions = tuple(
        AllowedPlaces(tuple(entry["paths"]), frozenset(entry.get("names", ())), entry["reason"])
        for entry in data.get("exception", ())
    )
    return Table(new_of, change_of, exceptions)


def pattern_of(names: list[str]) -> re.Pattern[str]:
    """Finds each of `names` as a whole word, the longest first."""
    choices = "|".join(re.escape(name) for name in sorted(names, key=len, reverse=True))
    return re.compile(rf"(?<!\w)(?:{choices})(?!\w)")


def places_in(pattern: re.Pattern[str], path: str, text: str) -> list[Place]:
    """Each retired name in `text`, with its line. Pure."""
    return [Place(path, number, found) for number, line in enumerate(text.splitlines(), 1) for found in pattern.findall(line)]


def tracked_files(roots: tuple[str, ...]) -> list[str]:
    """The files under `roots` that git tracks, without this table."""
    done = subprocess.run(["git", "-C", str(REPO_ROOT), "ls-files", "-z", "--", *roots], capture_output=True, text=True, check=True)
    own = TABLE.relative_to(REPO_ROOT).as_posix()
    return [path for path in done.stdout.split("\0") if path and path != own and Path(path).suffix in SUFFIXES]


def text_of(path: str) -> str:
    """The text of a tracked file; empty for a link and for a file that the worktree deleted."""
    file = REPO_ROOT / path
    return "" if file.is_symlink() or not file.is_file() else file.read_text(encoding="utf-8")


def unknown_new_names(table: Table) -> list[str]:
    """The rows whose new name no specification has: the change is not here yet, or the row is wrong."""
    words: set[str] = set()
    for path in tracked_files(SPECIFICATIONS):
        words.update(WORD.findall(text_of(path)))
    return [f"{table.change_of[old]}: {old}: no specification has the new name {new}"
            for old, new in table.new_of.items() if WORD.findall(new)[-1] not in words]


def main() -> int:
    table = load()
    pattern = pattern_of(list(table.new_of))
    found = [place for path in tracked_files(SHIPPED) for place in places_in(pattern, path, text_of(path))]
    used: set[AllowedPlaces] = set()
    refused: list[Place] = []
    for place in found:
        excuse = next((entry for entry in table.exceptions if entry.excuses(place.path, place.name)), None)
        if excuse is None:
            refused.append(place)
        else:
            used.add(excuse)
    faults = unknown_new_names(table)
    faults += [f"exception for {', '.join(entry.paths)}: it excuses nothing" for entry in table.exceptions if entry not in used]
    lines = list(faults)
    if "--names" in sys.argv[1:]:
        counts = Counter((table.change_of[p.name], p.name, p.path) for p in refused)
        lines += [f"{change}: {name} is {table.new_of[name]}: {path} ({count})" for (change, name, path), count in sorted(counts.items())]
    else:
        lines += [f"{p.path}:{p.line}: {p.name} is retired by {table.change_of[p.name]}: write {table.new_of[p.name]}" for p in refused]
    for line in lines:
        print(line)
    print(f"{len(table.new_of)} retired names, {len(refused)} places hold one, {len(faults)} faults of the table")
    return 1 if lines else 0


if __name__ == "__main__":
    sys.exit(main())
