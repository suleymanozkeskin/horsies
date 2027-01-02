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
# What a user of Perennial reads or installs. Not here: the tests, which name an old form to prove that it is refused, and
# the core, which has names of its own.
SHIPPED = (
    "README.md",
    "clients/python/README.md",
    "clients/python/perennial",
    "clients/python/examples",
    "clients/typescript/perennial",
    "clients/typescript/eslint-plugin/src",
    "clients/typescript/eslint-plugin/README.md",
    "clients/typescript/examples",
    "clients/rust/perennial/README.md",
    "clients/rust/perennial/src",
    "clients/rust/perennial/.agents",
    "clients/rust/examples",
    "spec/capability-table.md",
    "spec/model",
    "spec/programs",
    "spec/python",
    "spec/rust",
    "spec/typescript",
    "website/src/content",
    "website/public",
    "webui/src",
)
SUFFIXES = frozenset({
    ".py", ".pyi", ".ts", ".tsx", ".mts", ".js", ".rs", ".md", ".mdx", ".toml", ".json", ".txt", ".css", ".html",
})
SPECIFICATIONS = ("spec/python/perennial", "spec/typescript", "spec/rust/perennial/src")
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
    """`new_of`: the new name of each renamed name. `removed_of`: the reason for each removed name.
    `change_of`: the release or pull request that retired or removed it."""

    new_of: dict[str, str]
    removed_of: dict[str, str]
    change_of: dict[str, str]
    exceptions: tuple[AllowedPlaces, ...]

    @property
    def all_names(self) -> tuple[str, ...]:
        return (*self.new_of, *self.removed_of)

    def guidance_for(self, name: str) -> str:
        if name in self.new_of:
            return f"write {self.new_of[name]}"
        return f"removed ({self.removed_of[name]})"


@dataclass(frozen=True)
class Place:
    path: str
    line: int
    name: str


def load(path: Path = TABLE) -> Table:
    """The table. Raises `ValueError` when two changes retire or remove one name."""
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    new_of: dict[str, str] = {}
    removed_of: dict[str, str] = {}
    change_of: dict[str, str] = {}
    for change, rows in data.get("retired", {}).items():
        for old, new in rows.items():
            if old in change_of:
                raise ValueError(f"{old} is retired by {change_of[old]} and by {change}")
            if not isinstance(new, str) or not new.strip():
                raise ValueError(f"{change}: {old} has no replacement name")
            new_of[old], change_of[old] = new, change
    for change, rows in data.get("removed", {}).items():
        for old, reason in rows.items():
            if old in change_of:
                raise ValueError(f"{old} is retired by {change_of[old]} and by {change}")
            if not isinstance(reason, str) or not reason.strip():
                raise ValueError(f"{change}: {old} has no removal reason")
            removed_of[old], change_of[old] = reason, change
    if not change_of:
        raise ValueError(f"{path} lists no retired or removed name")
    exceptions = tuple(
        AllowedPlaces(tuple(entry["paths"]), frozenset(entry.get("names", ())), entry["reason"])
        for entry in data.get("exception", ())
    )
    return Table(new_of, removed_of, change_of, exceptions)


def pattern_of(names: list[str] | tuple[str, ...]) -> re.Pattern[str]:
    """Finds each of `names` as a whole word, the longest first."""
    choices = "|".join(re.escape(name) for name in sorted(names, key=len, reverse=True))
    return re.compile(rf"(?<!\w)(?:{choices})(?!\w)")


def places_in(pattern: re.Pattern[str], path: str, text: str) -> list[Place]:
    """Each retired name in `text`, with its line. Pure."""
    return [Place(path, number, found) for number, line in enumerate(text.splitlines(), 1) for found in pattern.findall(line)]


def tracked_files(roots: tuple[str, ...], repo_root: Path = REPO_ROOT) -> list[str]:
    """The files under `roots` that git tracks, without this table."""
    done = subprocess.run(["git", "-C", str(repo_root), "ls-files", "-z", "--", *roots], capture_output=True, text=True, check=True)
    own = TABLE.relative_to(REPO_ROOT).as_posix()
    return [path for path in done.stdout.split("\0") if path and path != own and Path(path).suffix in SUFFIXES]


def text_of(path: str, repo_root: Path = REPO_ROOT) -> str:
    """The text of a tracked file; empty for a link and for a file that the worktree deleted."""
    file = repo_root / path
    return "" if file.is_symlink() or not file.is_file() else file.read_text(encoding="utf-8")


def unknown_new_names(table: Table, repo_root: Path = REPO_ROOT) -> list[str]:
    """The rows whose new name no specification has: the change is not here yet, or the row is wrong."""
    words: set[str] = set()
    for path in tracked_files(SPECIFICATIONS, repo_root):
        words.update(WORD.findall(text_of(path, repo_root)))
    return [
        f"{table.change_of[old]}: {old}: no specification has the new name {new}"
        for old, new in table.new_of.items()
        if WORD.findall(new)[-1] not in words
    ]


def check_places(table: Table, places: list[Place], *, by_name: bool = False) -> tuple[list[str], int, list[str]]:
    """Filter `places` against `table.exceptions`, returning formatted refusal lines, refusal count, and unused-exception faults."""
    used: set[AllowedPlaces] = set()
    refused: list[Place] = []
    for place in places:
        excuse = next((entry for entry in table.exceptions if entry.excuses(place.path, place.name)), None)
        if excuse is None:
            refused.append(place)
        else:
            used.add(excuse)
    faults = [f"exception for {', '.join(entry.paths)}: it excuses nothing" for entry in table.exceptions if entry not in used]
    if by_name:
        counts = Counter((table.change_of[p.name], p.name, p.path) for p in refused)
        lines = [f"{change}: {name} is {table.guidance_for(name)}: {path} ({count})" for (change, name, path), count in sorted(counts.items())]
    else:
        lines = [f"{p.path}:{p.line}: {p.name} is retired by {table.change_of[p.name]}: {table.guidance_for(p.name)}" for p in refused]
    return lines, len(refused), faults


def main() -> int:
    table = load()
    pattern = pattern_of(table.all_names)
    found = [place for path in tracked_files(SHIPPED) for place in places_in(pattern, path, text_of(path))]
    refusal_lines, refused_count, unused_faults = check_places(table, found, by_name="--names" in sys.argv[1:])
    faults = unknown_new_names(table) + unused_faults
    lines = faults + refusal_lines
    for line in lines:
        print(line)
    print(f"{len(table.all_names)} retired names, {refused_count} places hold one, {len(faults)} faults of the table")
    return 1 if lines else 0


if __name__ == "__main__":
    sys.exit(main())
