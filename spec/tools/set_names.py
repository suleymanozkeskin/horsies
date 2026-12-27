"""The names of the exact sets (`model/set-names.toml`): one word order for the three clients.

`problem_of(table, name)` says why a public type name is refused, or `None`. The rule is closed: a set name with a word
outside the table is refused unless the table lists the name with a reason (`QueueCommandReason`). Run it alone to list
the refused names of the three projections, the exact sets that stand in the wrong module (`misplaced_names`), and the
listed names that no projection has: `python3 -I tools/set_names.py`.
"""

from __future__ import annotations

import re
import sys
import tomllib
from collections.abc import Iterable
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
CODE_SET = re.compile(rf"(\w+?){CODE_SET_SUFFIX}")
# The code sets of the end of a run or a step.
END_CODE_SET = re.compile(r"\w+End(Failure|Cancel|Deadline)")
# The last word of every set name.
SET_NAME = re.compile(rf"\w*(Outcome|Reason|Answer|{CODE_SET_SUFFIX})")
SUFFIXES = {"python": (".py", ".pyi"), "typescript": (".ts",), "rust": (".rs",)}
PROJECTIONS = {"python": "python/perennial", "typescript": "typescript", "rust": "rust/perennial/src"}


@dataclass(frozen=True)
class SetNames:
    """The words of the names. `rank`: the place of each word in a name. `refused`: a word and the word in its place.
    `sets_in_root` and `sets_also`: the exceptions of the module of the sets (`[sets_module]`). `outside` and
    `outside_code_sets`: the names, and the first words of the code sets, that the rule does not judge (`[[outside]]`)."""

    part_of: dict[str, str]
    rank: dict[str, int]
    refused: dict[str, str]
    sets_in_root: frozenset[str]
    sets_also: frozenset[str]
    outside: frozenset[str]
    outside_code_sets: frozenset[str]


def load(path: Path = TABLE) -> SetNames:
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    part_of: dict[str, str] = {}
    rank: dict[str, int] = {}
    for part in PARTS:
        for word in data["order"][part]:
            part_of[word] = part
            rank[word] = len(rank)
    module = data["sets_module"]
    return SetNames(part_of, rank, dict(data["refused_word"]), frozenset(module["in_root"]), frozenset(module["also"]),
                    frozenset(name for group in data["outside"] for name in group["names"]),
                    frozenset(stem for group in data["outside"] for stem in group["code_sets"]))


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


def outside_entry(table: SetNames, name: str) -> str | None:
    """The entry of `[[outside]]` that lists `name`: the name, or the first words of a code set. `None`: no entry."""
    if name in table.outside:
        return name
    code_set = CODE_SET.fullmatch(name)
    return code_set[1] if code_set is not None and code_set[1] in table.outside_code_sets else None


def wrong_order(table: SetNames, name: str) -> str | None:
    """Why the words of the set name `name` are not in the order of the table, with the ruled name. `None`: they are, the
    table lists the name outside the rule, or `name` is not made of one verb, one kind and other words of the table. Pure."""
    words = words_of(table, name)
    if words is None or outside_entry(table, name) is not None:
        return None
    meant = [table.refused.get(word, word) for word in words]
    parts = [table.part_of[word] for word in meant]
    if parts.count("verb") != 1 or parts.count("kind") != 1:
        return None
    ruled = in_order(table, meant)
    return None if ruled == name else f"the name of this set is {ruled}"


def is_ruled(table: SetNames, name: str) -> bool:
    """Whether one verb, one kind and other words of the table make `name`. Pure."""
    parts = [table.part_of[table.refused.get(word, word)] for word in words_of(table, name) or ()]
    return parts.count("verb") == 1 and parts.count("kind") == 1


def problem_of(table: SetNames, name: str) -> str | None:
    """Why the public type name `name` is refused, or `None`: its words are in another order, or it is a set name that the
    table does not rule and does not list. Pure."""
    if (order := wrong_order(table, name)) is not None:
        return order
    if SET_NAME.fullmatch(name) is None or outside_entry(table, name) is not None or is_ruled(table, name):
        return None
    return "no place, target, verb and kind of the table make this set name, and [[outside]] does not list it"


def is_in_sets_module(table: SetNames, name: str) -> bool:
    """Whether the public type `name` is an exact set, which the module of the sets exports and the root does not. Pure."""
    if name in table.sets_in_root:
        return False
    return name in table.sets_also or SET_NAME.fullmatch(name) is not None or END_CODE_SET.fullmatch(name) is not None


def type_names(language: str, path: Path) -> tuple[str, ...]:
    """The public type names that the sources at `path` (a file or a folder) declare."""
    files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.suffix in SUFFIXES[language])
    names: dict[str, None] = {}
    for file in files:
        if "node_modules" not in file.parts:
            names.update(dict.fromkeys(DECLARATION[language].findall(file.read_text(encoding="utf-8"))))
    return tuple(names)


def refused_names(language: str, path: Path) -> list[tuple[str, str]]:
    """Each refused type name of the sources at `path`, with its problem. The three projections hold public types only, so
    the closed rule judges them (`problem_of`). A client package also holds internal types and wire types: there, only the
    order of the words is judged (`wrong_order`)."""
    table = load()
    is_projection = path.resolve() == (API_DIR / PROJECTIONS[language]).resolve()
    judge = problem_of if is_projection else wrong_order
    found = ((name, judge(table, name)) for name in type_names(language, path))
    return [(name, problem) for name, problem in found if problem is not None]


def names_in_sets_module(language: str) -> frozenset[str]:
    """The names that the module of the sets exports in the projection of `language`."""
    folder = API_DIR / PROJECTIONS[language]
    match language:
        case "python":
            return frozenset(re.findall(r"\bas ([A-Z]\w*)", (folder / "sets.pyi").read_text(encoding="utf-8")))
        case "typescript":
            return frozenset(DECLARATION[language].findall((folder / "sets.d.ts").read_text(encoding="utf-8")))
        case "rust":
            source = next(folder.rglob("code_sets.rs")).read_text(encoding="utf-8")
            module = re.search(r"^pub mod in_sets \{(.*?)^\}", source, re.M | re.S)
            assert module is not None, "code_sets.rs has the module in_sets"
            return frozenset(re.findall(r"\b[A-Z]\w*", module[1]))
        case _:
            raise ValueError(f"no projection of the language {language}")


def misplaced(table: SetNames, declared: Iterable[str], in_sets: frozenset[str]) -> list[tuple[str, str]]:
    """Each public type of `declared` that stands in the other module than `is_in_sets_module` says, with the problem. Pure."""
    found: list[tuple[str, str]] = []
    for name in declared:
        match (is_in_sets_module(table, name), name in in_sets):
            case (True, False):
                found.append((name, "an exact set belongs in the module of the sets, and the root exports it"))
            case (False, True):
                found.append((name, "no exact set: it belongs in the root, and the module of the sets exports it"))
            case _:
                pass
    return found


def misplaced_names(language: str) -> list[tuple[str, str]]:
    """The public types of the projection of `language` that stand in the wrong module. In Rust the outcomes and the
    answers are enums that a program matches, so the root holds them: only the types of `code_sets.rs` are judged. The
    TypeScript file `shared.d.ts` is not judged: no entry exports its types."""
    folder = API_DIR / PROJECTIONS[language]
    match language:
        case "rust":
            judged = [next(folder.rglob("code_sets.rs"))]
        case "typescript":
            judged = [folder / "perennial.d.ts", folder / "sets.d.ts"]
        case _:
            judged = [folder]
    declared = [name for path in judged for name in type_names(language, path)]
    return misplaced(load(), declared, names_in_sets_module(language))


def unused_outside_entries() -> list[str]:
    """The entries of `[[outside]]` that no projection uses."""
    table = load()
    used = {outside_entry(table, name) for language, folder in PROJECTIONS.items()
            for name in type_names(language, API_DIR / folder)}
    return sorted((table.outside | table.outside_code_sets) - used)


def main() -> int:
    count = 0
    for entry in unused_outside_entries():
        count += 1
        print(f"[[outside]] lists {entry}, and no client has it")
    for language, folder in PROJECTIONS.items():
        for name, problem in refused_names(language, API_DIR / folder):
            count += 1
            print(f"{language}: {name}: {problem}")
        for name, problem in misplaced_names(language):
            count += 1
            print(f"{language}: {name}: {problem}")
    print(f"{count} refused set names")
    return 1 if count else 0


if __name__ == "__main__":
    sys.exit(main())
