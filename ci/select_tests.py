#!/usr/bin/env python3
"""Select the test commands of the fast verification check from changed paths.

Reads `ci/test-map.toml` and `ci/quarantine.toml`, takes changed repository
paths and prints the selected commands. The smoke groups always run, the
first matching rule of each path adds its groups, and a path that no rule
covers adds the named fallback group. Quarantined tests are left out of the
selected commands.

Usage:
  python3 ci/select_tests.py [options] <path>...
  git diff --name-only BASE | python3 ci/select_tests.py --stdin

Options:
  --map PATH         test map file (default: ci/test-map.toml of this checkout)
  --quarantine PATH  quarantine file (default: ci/quarantine.toml of this checkout)
  --format FORMAT    commands (default), tsv, or json
  --stdin            also read changed paths from stdin, one per line

Exit codes: 0 when the selection reads, 2 for usage or a config error.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import json
import re
import shlex
import sys
import tomllib
from pathlib import Path

RUNNERS: frozenset[str] = frozenset({"pytest", "cargo", "bun", "node", "shell"})
DEFAULT_MAP_PATH = Path(__file__).resolve().parent / "test-map.toml"
DEFAULT_QUARANTINE_PATH = Path(__file__).resolve().parent / "quarantine.toml"


class SelectionError(Exception):
    """The map, the quarantine file or a changed path is not valid."""


@dataclasses.dataclass(frozen=True, slots=True)
class Group:
    name: str
    command: str
    timeout_seconds: int
    runner: str
    targets: tuple[str, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class Rule:
    paths: tuple[str, ...]
    groups: tuple[str, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class TestMap:
    groups: dict[str, Group]
    smoke: tuple[str, ...]
    fallback_group: str
    rules: tuple[Rule, ...]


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


def _parse_group(name: str, raw: object) -> Group:
    table = _require_table(raw, f"groups.{name}")
    command = _require_nonempty_string(table.get("command"), f"groups.{name}.command")
    timeout = table.get("timeout_seconds")
    if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
        raise SelectionError(f"groups.{name}.timeout_seconds must be a positive integer")
    runner = _require_nonempty_string(table.get("runner"), f"groups.{name}.runner")
    if runner not in RUNNERS:
        allowed = ", ".join(sorted(RUNNERS))
        raise SelectionError(f"groups.{name}.runner must be one of {allowed}")
    targets_raw = table.get("targets", [])
    targets = _require_string_list(targets_raw, f"groups.{name}.targets")
    unknown = set(table) - {"command", "timeout_seconds", "runner", "targets"}
    if unknown:
        raise SelectionError(f"groups.{name} has unknown keys: {', '.join(sorted(unknown))}")
    return Group(name=name, command=command, timeout_seconds=timeout, runner=runner, targets=targets)


def load_test_map(path: Path) -> TestMap:
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise SelectionError(f"cannot read test map {path}: {exc}") from exc
    if document.get("version") != 1:
        raise SelectionError(f"{path}: version must be 1")
    unknown_top = set(document) - {"version", "smoke", "fallback", "rules", "groups"}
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
    raw_rules = document.get("rules", [])
    if not isinstance(raw_rules, list):
        raise SelectionError(f"{path}: rules must be a list of tables")
    rules: list[Rule] = []
    for index, raw in enumerate(raw_rules):
        table = _require_table(raw, f"rules[{index}]")
        paths = _require_string_list(table.get("paths"), f"rules[{index}].paths")
        names = _require_string_list(table.get("groups"), f"rules[{index}].groups")
        for name in names:
            if name not in groups:
                raise SelectionError(f"{path}: rules[{index}] names undefined group {name}")
        rules.append(Rule(paths=paths, groups=names))
    return TestMap(groups=groups, smoke=smoke, fallback_group=fallback_group, rules=tuple(rules))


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


def select_groups(test_map: TestMap, quarantine: tuple[QuarantineEntry, ...], changed_paths: list[str]) -> Selection:
    """Select the groups of the given changed paths. Pure."""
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
    groups = tuple(apply_quarantine(test_map.groups[name], quarantine) for name in selected_names)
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
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = _parse_arguments(argv)
    paths = list(args.paths)
    if args.stdin:
        paths.extend(line for line in sys.stdin.read().splitlines() if line.strip())
    try:
        test_map = load_test_map(args.map)
        quarantine = load_quarantine(args.quarantine) if args.quarantine.exists() else ()
        selection = select_groups(test_map, quarantine, paths)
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
