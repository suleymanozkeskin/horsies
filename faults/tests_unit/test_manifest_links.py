"""Static checks that every LINK entry of faults/manifest.toml names a test that exists."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import assert_never

from faults.runner.manifest import load_manifest
from faults.runner.model import CellKind, ManifestEntry, Ok, RunnerKind
from faults.runner.resolve import _TS_TEST_TITLE_RE, _extract_regex_titles, _ts_title_matches

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / "faults" / "manifest.toml"

_RUST_MOD_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*([;{])"
)
_RUST_FN_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\b"
)


def _strip_rust_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    return re.sub(r"//[^\n]*", "", text)


def _inline_module_lines(lines: list[str], start: int) -> tuple[list[str], int]:
    block = [lines[start]]
    balance = lines[start].count("{") - lines[start].count("}")
    end = start + 1
    while end < len(lines) and balance > 0:
        block.append(lines[end])
        balance += lines[end].count("{") - lines[end].count("}")
        end += 1
    text = "\n".join(block)
    inner_start = text.find("{") + 1
    inner_end = text.rfind("}")
    return text[inner_start:inner_end].splitlines(), end


def _collect_rust_segment(lines: list[str], prefix: tuple[str, ...], names: set[str]) -> None:
    index = 0
    while index < len(lines):
        line = lines[index]
        module = _RUST_MOD_RE.match(line)
        if module is not None and module.group(2) == "{":
            inner, next_index = _inline_module_lines(lines, index)
            _collect_rust_segment(inner, prefix + (module.group(1),), names)
            index = next_index
            continue
        function = _RUST_FN_RE.match(line)
        if function is not None:
            names.add("::".join(prefix + (function.group(1),)))
        index += 1


def _collect_rust_file(path: Path, prefix: tuple[str, ...], names: set[str], seen: set[Path]) -> None:
    resolved = path.resolve()
    if resolved in seen:
        return
    seen.add(resolved)
    lines = _strip_rust_comments(path.read_text(encoding="utf-8")).splitlines()
    index = 0
    while index < len(lines):
        line = lines[index]
        module = _RUST_MOD_RE.match(line)
        if module is not None:
            name = module.group(1)
            if module.group(2) == "{":
                inner, next_index = _inline_module_lines(lines, index)
                _collect_rust_segment(inner, prefix + (name,), names)
                index = next_index
                continue
            base = path.parent if path.name in {"lib.rs", "mod.rs", "main.rs"} else path.parent / path.stem
            for candidate in (base / f"{name}.rs", base / name / "mod.rs"):
                if candidate.is_file():
                    _collect_rust_file(candidate, prefix + (name,), names, seen)
                    break
        function = _RUST_FN_RE.match(line)
        if function is not None:
            names.add("::".join(prefix + (function.group(1),)))
        index += 1


def _core_test_names(cache: dict[str, set[str]]) -> set[str]:
    if "core" not in cache:
        names: set[str] = set()
        _collect_rust_file(REPO_ROOT / "core" / "src" / "lib.rs", (), names, set())
        cache["core"] = names
    return cache["core"]


def _external_target_path(entry: ManifestEntry) -> Path:
    match entry.cargo_manifest:
        case "clients/rust/tests/worker/Cargo.toml":
            folder = REPO_ROOT / "clients" / "rust" / "tests" / "worker" / "tests"
        case "clients/rust/tests/e2e/Cargo.toml":
            folder = REPO_ROOT / "clients" / "rust" / "tests" / "e2e" / "tests"
        case None:
            folder = REPO_ROOT / "clients" / "rust" / "horsies" / "tests"
        case other:
            raise AssertionError(f"manifest has cargo entry with an unhandled manifest: {other}")
    return folder / f"{entry.cargo_target}.rs"


def _external_target_names(path: Path, cache: dict[Path, tuple[set[str], str]]) -> tuple[set[str], str]:
    if path not in cache:
        names: set[str] = set()
        _collect_rust_file(path, (), names, set())
        cache[path] = (names, _strip_rust_comments(path.read_text(encoding="utf-8")))
    return cache[path]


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
    file_name, node = entry.id.split("::", 1)
    path = REPO_ROOT / file_name
    if not path.is_file():
        return f"pytest test file not found: {file_name}"
    if path not in cache:
        cache[path] = _python_definition_names(path)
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


def _cargo_missing(
    entry: ManifestEntry,
    core_cache: dict[str, set[str]],
    target_cache: dict[Path, tuple[set[str], str]],
) -> str | None:
    crate, exact, test_path = entry.id.split()
    if exact != "--exact":
        return f"cargo entry id has no --exact: {entry.id}"
    match crate:
        case "horsies-core":
            if test_path not in _core_test_names(core_cache):
                return f"cargo test not found in horsies-core: {test_path}"
            return None
        case "horsies" | "horsies-e2e" | "horsies-test-worker":
            path = _external_target_path(entry)
            if not path.is_file():
                return f"cargo test target not found: {path.relative_to(REPO_ROOT)}"
            names, text = _external_target_names(path, target_cache)
            final_name = test_path.split("::")[-1]
            if test_path not in names and re.search(rf"\b{re.escape(final_name)}\b", text) is None:
                return f"cargo test not found in {path.relative_to(REPO_ROOT)}: {test_path}"
            return None
        case other:
            return f"unhandled cargo crate in manifest entry: {other}"


def _manifest_link_entries() -> list[ManifestEntry]:
    loaded = load_manifest(MANIFEST_PATH)
    assert isinstance(loaded, Ok), loaded
    return [entry for entry in loaded.value.entries if entry.kind is CellKind.LINK]


def test_every_link_entry_names_an_existing_test() -> None:
    missing: list[str] = []
    python_cache: dict[Path, set[str]] = {}
    typescript_cache: dict[Path, set[str]] = {}
    core_cache: dict[str, set[str]] = {}
    target_cache: dict[Path, tuple[set[str], str]] = {}
    for entry in _manifest_link_entries():
        reason: str | None
        match entry.runner:
            case RunnerKind.PYTEST:
                reason = _pytest_missing(entry, python_cache)
            case RunnerKind.CARGO:
                reason = _cargo_missing(entry, core_cache, target_cache)
            case RunnerKind.TS_E2E | RunnerKind.TS_UNIT:
                reason = _typescript_missing(entry, typescript_cache)
            case RunnerKind.HARNESS_ROW | RunnerKind.MISSING:
                assert_never(entry.runner)
            case unreachable:
                assert_never(unreachable)
        if reason is not None:
            missing.append(f"{entry.cell} | {entry.runner.value} | {entry.id}: {reason}")
    assert not missing, "\n".join(missing)
