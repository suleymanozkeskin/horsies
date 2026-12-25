"""The names of the exact sets (`model/set-names.toml`): one word order for the three clients.

`problem_of(table, name)` says why a public type name is refused, or `None`. A name that holds a word outside the table
(`QueueCommandReason`) is not judged. Run it alone to list the refused names of the three projections:
`python3 -I tools/set_names.py`.
"""

from __future__ import annotations

import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

API_DIR = Path(__file__).resolve().parent.parent
TABLE = API_DIR / "model" / "set-names.toml"
PARTS = ("place", "qualifier", "target", "verb", "kind")
# How each language declares a public type at the start of a line.
DECLARATION = {
    "python": re.compile(r"^(?:type|class) ([A-Z]\w*)", re.M),
    "typescript": re.compile(r"^export (?:type|interface) ([A-Z]\w*)", re.M),
    "rust": re.compile(r"^pub (?:type|enum|struct) ([A-Z]\w*)", re.M),
}
# The last words of a code set: the reason class, or the union of the classes of a call (TypeScript).
CODE_SET_SUFFIX = r"(Transient|Deploy|Invalid|CallerCause|Faults|TransactionFailure)"
SUFFIXES = {"python": (".py", ".pyi"), "typescript": (".ts",), "rust": (".rs",)}
PROJECTIONS = {"python": "python/horsies", "typescript": "typescript", "rust": "rust/horsies/src"}


@dataclass(frozen=True)
class SetNames:
    """The words of the names. `rank`: the place of each word in a name. `refused`: a word and the word in its place.
    `sets_places`, `sets_profiles` and `sets_also`: what the module of the sets exports (`[sets_module]`)."""

    part_of: dict[str, str]
    rank: dict[str, int]
    refused: dict[str, str]
    sets_places: frozenset[str]
    sets_profiles: frozenset[str]
    sets_also: frozenset[str]


def load(path: Path = TABLE) -> SetNames:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    part_of: dict[str, str] = {}
    rank: dict[str, int] = {}
    for part in PARTS:
        for word in data["order"][part]:
            part_of[word] = part
            rank[word] = len(rank)
    module = data["sets_module"]
    return SetNames(part_of, rank, dict(data["refused_word"]), frozenset(module["place"]), frozenset(module["profile"]),
                    frozenset(module["also"]))


def words_of(table: SetNames, name: str) -> tuple[str, ...] | None:
    """The words of `name`, the longest first at each place, or `None` when a part of it is no word of the table."""
    known = sorted([*table.part_of, *table.refused], key=len, reverse=True)
    words: list[str] = []
    rest = name
    while rest:
        word = next((w for w in known if rest.startswith(w) and not rest[len(w):len(w) + 1].islower()), None)
        if word is None:
            return None
        words.append(word)
        rest = rest[len(word):]
    return tuple(words)


def in_order(table: SetNames, words: list[str]) -> str:
    """The name that the words make in the order of the table."""
    return "".join(sorted(words, key=lambda word: table.rank[word]))


def ruled_name(table: SetNames, place: str, call: str, kind: str) -> str:
    """The name of a set of the call `call` (a model verb, `send_batch_keyed`) at `place`. Raises `KeyError` for a verb
    with a word outside the table: the model names such a set itself."""
    pascal = "".join(part.capitalize() for part in call.split("_"))
    words = words_of(table, pascal)
    if words is None:
        raise KeyError(pascal)
    return in_order(table, [place, *words, kind])


def problem_of(table: SetNames, name: str) -> str | None:
    """Why `name` is refused, with the name of the rule, or `None`. Pure."""
    words = words_of(table, name)
    if words is None:
        return None
    meant = [table.refused.get(word, word) for word in words]
    parts = [table.part_of[word] for word in meant]
    if parts.count("verb") != 1 or parts.count("kind") != 1:
        return None
    ruled = in_order(table, meant)
    return None if ruled == name else f"the name of this set is {ruled}"


def is_in_sets_module(table: SetNames, name: str) -> bool:
    """Whether the module of the sets exports the outcome, reason or answer set `name`. The code sets (`TxSendDeploy`)
    follow their profile: `is_code_set_in_sets_module`."""
    if name in table.sets_also:
        return True
    words = words_of(table, name)
    if words is None or words[0] not in table.sets_places or any(word in table.refused for word in words):
        return False
    parts = [table.part_of[word] for word in words]
    return parts.count("verb") == 1 and parts.count("kind") == 1


def is_code_set_in_sets_module(table: SetNames, name: str) -> bool:
    """Whether `name` is a code set of a profile of the module: the profile in PascalCase and one more word or two
    (`TxSendDeploy`, `TxSendTransactionFailure`)."""
    return any(re.fullmatch("".join(part.capitalize() for part in profile.split("_")) + CODE_SET_SUFFIX, name)
               for profile in table.sets_profiles)


def type_names(language: str, path: Path) -> tuple[str, ...]:
    """The public type names that the sources at `path` (a file or a folder) declare."""
    files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.suffix in SUFFIXES[language])
    names: dict[str, None] = {}
    for file in files:
        if "node_modules" not in file.parts:
            names.update(dict.fromkeys(DECLARATION[language].findall(file.read_text(encoding="utf-8"))))
    return tuple(names)


def refused_names(language: str, path: Path) -> list[tuple[str, str]]:
    """Each refused type name of the sources at `path`, with its problem."""
    table = load()
    found = ((name, problem_of(table, name)) for name in type_names(language, path))
    return [(name, problem) for name, problem in found if problem is not None]


def main() -> int:
    count = 0
    for language, folder in PROJECTIONS.items():
        for name, problem in refused_names(language, API_DIR / folder):
            count += 1
            print(f"{language}: {name}: {problem}")
    print(f"{count} refused set names")
    return 1 if count else 0


if __name__ == "__main__":
    sys.exit(main())
