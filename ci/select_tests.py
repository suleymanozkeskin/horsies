#!/usr/bin/env python3
"""Select the test commands of the fast verification check from changed paths.

Reads `ci/test-map.toml` and `ci/quarantine.toml`, takes changed repository
paths and prints the selected commands. The smoke groups always run, the
first matching `[[rules]]` entry of each path adds its groups, every matching
`[[lint]]` entry adds its groups, and a path that no rule covers adds the named
fallback group. A changed path of a `[[changed_tests]]` entry that is still a
file adds one group that runs that file. Quarantined tests are left out of the
selected commands.

Usage:
  python3 ci/select_tests.py [options] <path>...
  git diff --name-only BASE | python3 ci/select_tests.py --stdin

Options:
  --map PATH         test map file (default: ci/test-map.toml of this checkout)
  --quarantine PATH  quarantine file (default: ci/quarantine.toml of this checkout)
  --format FORMAT    commands (default), tsv, or json
  --stdin            also read changed paths from stdin, one per line
  --root DIR         checkout whose files say which changed paths still exist
                     (default: the checkout of this script)

Exit codes: 0 when the selection reads, 2 for usage or a config error.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import enum
import json
import re
import shlex
import sys
import tomllib
from pathlib import Path

RUNNERS: frozenset[str] = frozenset({"pytest", "cargo", "bun", "node", "shell"})
DEFAULT_MAP_PATH = Path(__file__).resolve().parent / "test-map.toml"
DEFAULT_QUARANTINE_PATH = Path(__file__).resolve().parent / "quarantine.toml"
DEFAULT_ROOT = Path(__file__).resolve().parent.parent
CLIENTS: frozenset[str] = frozenset({"python", "typescript", "rust"})
PLACEHOLDERS: frozenset[str] = frozenset({"file", "stem"})
_PLACEHOLDER_RE = re.compile(r"(?<!\$)\{([^{}]*)\}")


class SelectionError(Exception):
    """The map, the quarantine file or a changed path is not valid."""


class Lane(enum.StrEnum):
    """What a command uses, which says what may run beside it."""

    STATIC = "static"
    """No database, no worker and no Cargo build lock."""
    CARGO = "cargo"
    """No database and no worker; takes the Cargo build lock."""
    LIVE = "live"
    """A database or a worker: load from another command disturbs its timing."""


@dataclasses.dataclass(frozen=True, slots=True)
class Group:
    name: str
    command: str
    timeout_seconds: int
    runner: str
    targets: tuple[str, ...]
    lane: Lane


@dataclasses.dataclass(frozen=True, slots=True)
class Rule:
    paths: tuple[str, ...]
    groups: tuple[str, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class ChangedTests:
    """The changed test files of one client that run themselves."""

    client: str
    paths: tuple[str, ...]
    root: str
    command: str
    runner: str
    timeout_seconds: int


@dataclasses.dataclass(frozen=True, slots=True)
class TestMap:
    groups: dict[str, Group]
    smoke: tuple[str, ...]
    fallback_group: str
    rules: tuple[Rule, ...]
    lint: tuple[Rule, ...]
    changed_tests: tuple[ChangedTests, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class QuarantineEntry:
    test: str
    owner: str
    date: str
    evidence: str


@dataclasses.dataclass(frozen=True, slots=True)
class Selection:
    groups: tuple[Group, ...]
    changed_paths: tuple[str, ...]
    fallback_paths: tuple[str, ...]


def _require_table(value: object, where: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise SelectionError(f"{where} must be a table")
    return value


def _require_nonempty_string(value: object, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SelectionError(f"{where} must be a non-empty string")
    return value


def _require_string_list(value: object, where: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise SelectionError(f"{where} must be a list of strings")
    items: list[str] = []
    for index, item in enumerate(value):
        items.append(_require_nonempty_string(item, f"{where}[{index}]"))
    return tuple(items)


def _require_timeout(value: object, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise SelectionError(f"{where} must be a positive integer")
    return value


def _require_runner(value: object, where: str) -> str:
    runner = _require_nonempty_string(value, where)
    if runner not in RUNNERS:
        allowed = ", ".join(sorted(RUNNERS))
        raise SelectionError(f"{where} must be one of {allowed}")
    return runner


def _require_lane(value: object, where: str) -> Lane:
    text = _require_nonempty_string(value, where)
    try:
        return Lane(text)
    except ValueError as exc:
        allowed = ", ".join(lane.value for lane in Lane)
        raise SelectionError(f"{where} must be one of {allowed}") from exc


def _reject_unknown_keys(table: dict[str, object], known: set[str], where: str) -> None:
    unknown = set(table) - known
    if unknown:
        raise SelectionError(f"{where} has unknown keys: {', '.join(sorted(unknown))}")


def _parse_group(name: str, raw: object) -> Group:
    where = f"groups.{name}"
    table = _require_table(raw, where)
    _reject_unknown_keys(table, {"command", "timeout_seconds", "runner", "targets", "lane"}, where)
    return Group(
        name=name,
        command=_require_nonempty_string(table.get("command"), f"{where}.command"),
        timeout_seconds=_require_timeout(table.get("timeout_seconds"), f"{where}.timeout_seconds"),
        runner=_require_runner(table.get("runner"), f"{where}.runner"),
        targets=_require_string_list(table.get("targets", []), f"{where}.targets"),
        lane=_require_lane(table.get("lane"), f"{where}.lane"),
    )


def _parse_rules(raw_rules: object, section: str, path: Path, groups: dict[str, Group]) -> tuple[Rule, ...]:
    if not isinstance(raw_rules, list):
        raise SelectionError(f"{path}: {section} must be a list of tables")
    parsed: list[Rule] = []
    for index, raw in enumerate(raw_rules):
        where = f"{section}[{index}]"
        table = _require_table(raw, where)
        _reject_unknown_keys(table, {"paths", "groups"}, where)
        paths = _require_string_list(table.get("paths"), f"{where}.paths")
        names = _require_string_list(table.get("groups"), f"{where}.groups")
        for name in names:
            if name not in groups:
                raise SelectionError(f"{path}: {where} names undefined group {name}")
        parsed.append(Rule(paths=paths, groups=names))
    return tuple(parsed)


def _parse_changed_tests(raw_entries: object, path: Path) -> tuple[ChangedTests, ...]:
    if not isinstance(raw_entries, list):
        raise SelectionError(f"{path}: changed_tests must be a list of tables")
    parsed: list[ChangedTests] = []
    for index, raw in enumerate(raw_entries):
        where = f"changed_tests[{index}]"
        table = _require_table(raw, where)
        _reject_unknown_keys(table, {"client", "paths", "root", "command", "runner", "timeout_seconds"}, where)
        client = _require_nonempty_string(table.get("client"), f"{where}.client")
        if client not in CLIENTS:
            raise SelectionError(f"{where}.client must be one of {', '.join(sorted(CLIENTS))}")
        command = _require_nonempty_string(table.get("command"), f"{where}.command")
        unknown = set(_PLACEHOLDER_RE.findall(command)) - PLACEHOLDERS
        if unknown:
            raise SelectionError(f"{where}.command has unknown placeholders: {', '.join(sorted(unknown))}")
        parsed.append(
            ChangedTests(
                client=client,
                paths=_require_string_list(table.get("paths"), f"{where}.paths"),
                root=_require_nonempty_string(table.get("root"), f"{where}.root"),
                command=command,
                runner=_require_runner(table.get("runner"), f"{where}.runner"),
                timeout_seconds=_require_timeout(table.get("timeout_seconds"), f"{where}.timeout_seconds"),
            )
        )
    return tuple(parsed)


def load_test_map(path: Path) -> TestMap:
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise SelectionError(f"cannot read test map {path}: {exc}") from exc
    if document.get("version") != 1:
        raise SelectionError(f"{path}: version must be 1")
    unknown_top = set(document) - {"version", "smoke", "fallback", "rules", "lint", "changed_tests", "groups"}
    if unknown_top:
        raise SelectionError(f"{path}: unknown top-level keys: {', '.join(sorted(unknown_top))}")
    raw_groups = _require_table(document.get("groups"), "groups")
    groups: dict[str, Group] = {}
    for name, raw in raw_groups.items():
        groups[str(name)] = _parse_group(str(name), raw)
    if not groups:
        raise SelectionError(f"{path}: groups must not be empty")
    smoke_table = _require_table(document.get("smoke"), "smoke")
    smoke = _require_string_list(smoke_table.get("groups"), "smoke.groups")
    for name in smoke:
        if name not in groups:
            raise SelectionError(f"{path}: smoke group {name} is not defined in groups")
    if len(set(smoke)) != len(smoke):
        raise SelectionError(f"{path}: smoke.groups has a repeated name")
    fallback_table = _require_table(document.get("fallback"), "fallback")
    fallback_group = _require_nonempty_string(fallback_table.get("group"), "fallback.group")
    if fallback_group not in groups:
        raise SelectionError(f"{path}: fallback group {fallback_group} is not defined in groups")
    rules = _parse_rules(document.get("rules", []), "rules", path, groups)
    lint = _parse_rules(document.get("lint", []), "lint", path, groups)
    changed_tests = _parse_changed_tests(document.get("changed_tests", []), path)
    return TestMap(
        groups=groups,
        smoke=smoke,
        fallback_group=fallback_group,
        rules=rules,
        lint=lint,
        changed_tests=changed_tests,
    )


def load_quarantine(path: Path) -> tuple[QuarantineEntry, ...]:
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise SelectionError(f"cannot read quarantine file {path}: {exc}") from exc
    if document.get("version") != 1:
        raise SelectionError(f"{path}: version must be 1")
    raw_entries = document.get("entries")
    if not isinstance(raw_entries, list):
        raise SelectionError(f"{path}: entries must be a list of tables")
    expected = {"test", "owner", "date", "evidence"}
    entries: list[QuarantineEntry] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_entries):
        table = _require_table(raw, f"entries[{index}]")
        unknown = set(table) - expected
        missing = expected - set(table)
        if missing:
            raise SelectionError(f"{path}: entries[{index}] lacks {', '.join(sorted(missing))}")
        if unknown:
            raise SelectionError(f"{path}: entries[{index}] has unknown keys: {', '.join(sorted(unknown))}")
        test = _require_nonempty_string(table.get("test"), f"entries[{index}].test")
        owner = _require_nonempty_string(table.get("owner"), f"entries[{index}].owner")
        date = _require_nonempty_string(table.get("date"), f"entries[{index}].date")
        evidence = _require_nonempty_string(table.get("evidence"), f"entries[{index}].evidence")
        try:
            parsed = datetime.date.fromisoformat(date)
        except ValueError as exc:
            raise SelectionError(f"{path}: entries[{index}].date is not YYYY-MM-DD: {date}") from exc
        if parsed.isoformat() != date:
            raise SelectionError(f"{path}: entries[{index}].date is not YYYY-MM-DD: {date}")
        if test in seen:
            raise SelectionError(f"{path}: entries[{index}] repeats test id {test}")
        seen.add(test)
        entries.append(QuarantineEntry(test=test, owner=owner, date=date, evidence=evidence))
    return tuple(entries)


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    parts: list[str] = ["^"]
    index = 0
    while index < len(pattern):
        if pattern.startswith("**/", index):
            parts.append("(?:.*/)?")
            index += 3
        elif pattern.startswith("**", index):
            parts.append(".*")
            index += 2
        elif pattern[index] == "*":
            parts.append("[^/]*")
            index += 1
        elif pattern[index] == "?":
            parts.append("[^/]")
            index += 1
        else:
            parts.append(re.escape(pattern[index]))
            index += 1
    parts.append("$")
    return re.compile("".join(parts))


def normalize_path(path: str) -> str:
    cleaned = path.strip().replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return cleaned.lstrip("/")


def _test_file_of(test_id: str) -> tuple[str, str]:
    file_part, separator, title = test_id.partition("::")
    if not separator:
        return normalize_path(file_part), ""
    return normalize_path(file_part), title


def _file_matches(file_part: str, targets: tuple[str, ...]) -> bool:
    for target in targets:
        clean = target.rstrip("/")
        if file_part == clean or file_part.startswith(clean + "/"):
            return True
    return False


def _append_pytest_deselects(command: str, entries: list[QuarantineEntry]) -> str:
    additions = [f"--deselect {shlex.quote(entry.test)}" for entry in entries]
    return command + " " + " ".join(additions)


def _append_cargo_skips(command: str, entries: list[QuarantineEntry]) -> str:
    additions = [f"--skip {shlex.quote(entry.test)}" for entry in entries]
    if " -- " not in command:
        command += " --"
    return command + " " + " ".join(additions)


def _escape_title(title: str) -> str:
    return re.escape(title).replace("\\ ", " ")


def _combine_bun_pattern(existing: str, excluded_titles: list[str]) -> str:
    excluded = "|".join(_escape_title(title) for title in excluded_titles)
    if existing:
        return f"^(?=.*(?:{existing}))(?!.*(?:{excluded})).*$"
    return f"^(?!.*(?:{excluded})).*$"


_BUN_PATTERN_RE = re.compile(
    r"(?P<prefix>(?:--test-name-pattern|-t)(?:=|\s+))(?P<value>'[^']*'|\"[^\"]*\"|\S+)"
)


def _append_bun_skip(command: str, entries: list[QuarantineEntry]) -> str:
    titles = [title for entry in entries for _, title in [_test_file_of(entry.test)] if title]
    if not titles:
        return command
    match = _BUN_PATTERN_RE.search(command)
    if match is not None:
        raw_value = match.group("value")
        existing = raw_value[1:-1] if raw_value[:1] in ("'", '"') else raw_value
        combined = _combine_bun_pattern(existing, titles)
        return command[: match.start()] + match.group("prefix") + shlex.quote(combined) + command[match.end() :]
    combined = _combine_bun_pattern("", titles)
    return command + " --test-name-pattern " + shlex.quote(combined)


def _append_node_skip(command: str, entries: list[QuarantineEntry]) -> str:
    titles = [title for entry in entries for _, title in [_test_file_of(entry.test)] if title]
    if not titles:
        return command
    pattern = "|".join(_escape_title(title) for title in titles)
    argument = f"--test-skip-pattern {shlex.quote(pattern)}"
    marker = "node --test "
    if marker in command:
        return command.replace(marker, marker + argument + " ", 1)
    return command + " " + argument


def apply_quarantine(group: Group, quarantine: tuple[QuarantineEntry, ...]) -> Group:
    """Return the group with its quarantined tests left out. Pure."""
    if not quarantine or group.runner == "shell":
        return group
    relevant: list[QuarantineEntry] = []
    for entry in quarantine:
        file_part, _ = _test_file_of(entry.test)
        if group.runner == "cargo":
            if any(target in entry.test or entry.test in target for target in group.targets):
                relevant.append(entry)
        elif group.runner in ("pytest", "bun", "node"):
            if _file_matches(file_part, group.targets):
                relevant.append(entry)
    if not relevant:
        return group
    match group.runner:
        case "pytest":
            command = _append_pytest_deselects(group.command, relevant)
        case "cargo":
            command = _append_cargo_skips(group.command, relevant)
        case "bun":
            command = _append_bun_skip(group.command, relevant)
        case "node":
            command = _append_node_skip(group.command, relevant)
        case "shell":
            command = group.command
        case unreachable:
            raise SelectionError(f"no quarantine rule for runner {unreachable}")
    return dataclasses.replace(group, command=command)


def _matching_rule(path: str, rules: tuple[Rule, ...], compiled: list[tuple[Rule, tuple[re.Pattern[str], ...]]]) -> Rule | None:
    for rule, patterns in compiled:
        if any(pattern.match(path) for pattern in patterns):
            return rule
    return None


def _changed_test_group(entry: ChangedTests, path: str, quarantine: tuple[QuarantineEntry, ...]) -> Group:
    """The group that runs one changed test file, with its quarantined tests left out. Pure."""
    file = path if entry.root == "." else path.removeprefix(entry.root.rstrip("/") + "/")
    values = {"file": shlex.quote(file), "stem": shlex.quote(Path(path).stem)}
    command = _PLACEHOLDER_RE.sub(lambda match: values[match.group(1)], entry.command)
    if entry.root != ".":
        command = f"cd {shlex.quote(entry.root)} && {command}"
    group = Group(
        name=f"{entry.client}-scenario-{Path(path).stem}",
        command=command,
        timeout_seconds=entry.timeout_seconds,
        runner=entry.runner,
        targets=(path,),
        lane=Lane.LIVE,
    )
    if entry.runner != "cargo":
        return apply_quarantine(group, quarantine)
    # A cargo test id names no file. Every cargo id (no path separator) is skipped:
    # a skip of a test that this binary does not hold changes nothing.
    skipped = [item for item in quarantine if "/" not in item.test]
    if not skipped:
        return group
    return dataclasses.replace(group, command=_append_cargo_skips(group.command, skipped))


def _contains(outer: Group, inner: Group) -> bool:
    """Whether `outer` runs every test of `inner` and more. Two groups that run the same tests do not contain each other,
    so neither is left out. Pure."""
    return outer.name != inner.name and _runs_every_test_of(outer, inner) and not _runs_every_test_of(inner, outer)


def _runs_every_test_of(outer: Group, inner: Group) -> bool:
    """Whether the cargo command of `outer` names each crate and each feature of `inner`, is equal in the other words, and
    has for each filter of `inner` one that matches it: a part of it, or with `--exact` the same name. Pure."""
    if outer.runner != "cargo" or inner.runner != "cargo":
        return False
    if not _targets_are_filters(outer) or not _targets_are_filters(inner):
        return False
    outer_crates, outer_features, outer_rest = _parts_of_a_cargo_command(outer)
    inner_crates, inner_features, inner_rest = _parts_of_a_cargo_command(inner)
    if outer_rest != inner_rest or not inner_crates <= outer_crates or not inner_features <= outer_features:
        return False
    if "--exact" in outer_rest:
        return set(inner.targets) <= set(outer.targets)
    return all(any(wide in narrow for wide in outer.targets) for narrow in inner.targets)


def _targets_are_filters(group: Group) -> bool:
    """Whether the group has targets and each one is a word of its command. Pure."""
    return bool(group.targets) and set(group.targets) <= set(shlex.split(group.command))


def _parts_of_a_cargo_command(group: Group) -> tuple[frozenset[str], frozenset[str], tuple[str, ...]]:
    """The crates, the features and the other words of the command of `group`, without its filters. Pure."""
    crates: set[str] = set()
    features: set[str] = set()
    rest: list[str] = []
    words = iter(shlex.split(group.command))
    for word in words:
        match word:
            case "-p":
                crates.add(next(words, ""))
            case "--features":
                features.update(next(words, "").split(","))
            case "--skip":
                rest.extend((word, next(words, "")))
            case "--":
                continue
            case _ if word not in group.targets:
                rest.append(word)
    return frozenset(crates), frozenset(features), tuple(rest)


def without_contained_groups(groups: tuple[Group, ...]) -> tuple[Group, ...]:
    """`groups` with no group whose tests another group of them runs. Pure."""
    return tuple(inner for inner in groups if not any(_contains(outer, inner) for outer in groups))


def select_groups(
    test_map: TestMap,
    quarantine: tuple[QuarantineEntry, ...],
    changed_paths: list[str],
    existing_paths: frozenset[str],
) -> Selection:
    """Select the groups of the given changed paths. Pure.

    `existing_paths` are the changed paths that are still files: a deleted test
    file runs no group of its own.
    """
    paths = tuple(normalize_path(path) for path in changed_paths if normalize_path(path))
    compiled = [(rule, tuple(_glob_to_regex(pattern) for pattern in rule.paths)) for rule in test_map.rules]
    selected_names: list[str] = []
    seen: set[str] = set()

    def add(name: str) -> None:
        if name not in seen:
            seen.add(name)
            selected_names.append(name)

    for name in test_map.smoke:
        add(name)
    compiled_lint = [(rule, tuple(_glob_to_regex(pattern) for pattern in rule.paths)) for rule in test_map.lint]
    for path in paths:
        for rule, patterns in compiled_lint:
            if any(pattern.match(path) for pattern in patterns):
                for name in rule.groups:
                    add(name)
    uncovered: list[str] = []
    if not paths:
        uncovered.append("")
    for path in paths:
        rule = _matching_rule(path, test_map.rules, compiled)
        if rule is None:
            uncovered.append(path)
            continue
        for name in rule.groups:
            add(name)
    if uncovered:
        add(test_map.fallback_group)
    groups = without_contained_groups(
        tuple(apply_quarantine(test_map.groups[name], quarantine) for name in selected_names)
    )
    for entry in test_map.changed_tests:
        patterns = tuple(_glob_to_regex(pattern) for pattern in entry.paths)
        groups += tuple(
            _changed_test_group(entry, path, quarantine)
            for path in dict.fromkeys(paths)
            if path in existing_paths and any(pattern.match(path) for pattern in patterns)
        )
    return Selection(groups=groups, changed_paths=paths, fallback_paths=tuple(uncovered))


def selection_to_json(selection: Selection) -> dict[str, object]:
    return {
        "changed_paths": list(selection.changed_paths),
        "fallback_paths": list(selection.fallback_paths),
        "groups": [
            {
                "name": group.name,
                "command": group.command,
                "timeout_seconds": group.timeout_seconds,
                "runner": group.runner,
                "targets": list(group.targets),
                "lane": group.lane.value,
            }
            for group in selection.groups
        ],
    }


def _parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Select the test commands of changed repository paths.")
    parser.add_argument("paths", nargs="*", help="changed repository paths")
    parser.add_argument("--map", type=Path, default=DEFAULT_MAP_PATH, help="test map file")
    parser.add_argument("--quarantine", type=Path, default=DEFAULT_QUARANTINE_PATH, help="quarantine file")
    parser.add_argument("--format", choices=("commands", "tsv", "json"), default="commands")
    parser.add_argument("--stdin", action="store_true", help="also read changed paths from stdin")
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help="checkout of the changed paths")
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = _parse_arguments(argv)
    paths = list(args.paths)
    if args.stdin:
        paths.extend(line for line in sys.stdin.read().splitlines() if line.strip())
    try:
        test_map = load_test_map(args.map)
        quarantine = load_quarantine(args.quarantine) if args.quarantine.exists() else ()
        existing = frozenset(
            path for path in map(normalize_path, paths) if path and (args.root / path).is_file()
        )
        selection = select_groups(test_map, quarantine, paths, existing)
    except SelectionError as exc:
        print(f"select_tests: {exc}", file=sys.stderr)
        return 2
    match args.format:
        case "commands":
            for group in selection.groups:
                print(group.command)
        case "tsv":
            for group in selection.groups:
                print(f"{group.name}\t{group.timeout_seconds}\t{group.command}")
        case "json":
            print(json.dumps(selection_to_json(selection), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
