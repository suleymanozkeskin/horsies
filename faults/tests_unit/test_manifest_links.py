"""Static checks that every LINK entry of faults/manifest.toml names a test that exists."""

from __future__ import annotations

import ast
from pathlib import Path
from typing import assert_never

from faults.runner.cargo_names import cargo_entry_problem
from faults.runner.manifest import load_manifest
from faults.runner.model import CellKind, ManifestEntry, Ok, RunnerKind
from faults.runner.resolve import (
    _TS_TEST_TITLE_RE,
    _extract_regex_titles,
    _ts_title_matches,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / "faults" / "manifest.toml"


def _python_definition_names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names: set[str] = set()

    def walk(node: ast.AST, prefix: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            match child:
                case ast.FunctionDef() | ast.AsyncFunctionDef():
                    names.add("::".join(prefix + (child.name,)))
                    walk(child, prefix + (child.name,))
                case ast.ClassDef():
                    walk(child, prefix + (child.name,))
                case _:
                    walk(child, prefix)

    walk(tree, ())
    return names


def _pytest_missing(entry: ManifestEntry, cache: dict[Path, set[str]]) -> str | None:
    file_name, _, node = entry.id.partition("::")
    path = REPO_ROOT / file_name
    if not path.is_file():
        return f"pytest test file not found: {file_name}"
    if path not in cache:
        cache[path] = _python_definition_names(path)
    if node == "":
        # The entry names the whole file.
        if any(name.rpartition("::")[2].startswith("test_") for name in cache[path]):
            return None
        return f"pytest test file has no test: {file_name}"
    base_node = node.split("[", 1)[0]
    if base_node not in cache[path]:
        return f"pytest test not found: {entry.id}"
    return None


def _typescript_missing(entry: ManifestEntry, cache: dict[Path, set[str]]) -> str | None:
    file_name, title = entry.id.split("::", 1)
    path = REPO_ROOT / file_name
    if not path.is_file():
        return f"TypeScript test file not found: {file_name}"
    if path not in cache:
        cache[path] = _extract_regex_titles(path, _TS_TEST_TITLE_RE)
    if not _ts_title_matches(title, cache[path]):
        return f"TypeScript test title not found: {entry.id}"
    return None


def _manifest_link_entries() -> list[ManifestEntry]:
    loaded = load_manifest(MANIFEST_PATH)
    assert isinstance(loaded, Ok), loaded
    return [entry for entry in loaded.value.entries if entry.kind is CellKind.LINK]


def test_every_link_entry_names_an_existing_test() -> None:
    missing: list[str] = []
    python_cache: dict[Path, set[str]] = {}
    typescript_cache: dict[Path, set[str]] = {}
    for entry in _manifest_link_entries():
        reason: str | None
        match entry.runner:
            case RunnerKind.PYTEST:
                reason = _pytest_missing(entry, python_cache)
            case RunnerKind.CARGO:
                reason = cargo_entry_problem(REPO_ROOT, entry)
            case RunnerKind.TS_E2E | RunnerKind.TS_UNIT:
                reason = _typescript_missing(entry, typescript_cache)
            case RunnerKind.HARNESS_ROW | RunnerKind.MISSING:
                assert_never(entry.runner)
            case unreachable:
                assert_never(unreachable)
        if reason is not None:
            missing.append(f"{entry.cell} | {entry.runner.value} | {entry.id}: {reason}")
    assert not missing, "\n".join(missing)
