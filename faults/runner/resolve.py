"""Offline resolution (``--resolve-only``) across pytest, cargo, TypeScript, and harness rows."""

from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, assert_never

from faults.runner.model import Err, ManifestEntry, Ok, Outcome, Requirement, RunnerKind
from faults.runner.safety import (
    FORBIDDEN_ENV_VARS,
    PGBOUNCER_GATE_ENV,
    PGBOUNCER_TX_URL_ENV,
    TEST_DB_URL_ENV,
)

# Non-routable sentinel URL used solely so pytest --collect-only can import e2e
# task modules that read HORSIES_TEST_DATABASE_URL at module import time without
# ever opening a database connection.
RESOLVE_ONLY_SENTINEL_URL: Final = 'postgresql://resolve-only:unused@127.0.0.1:1/resolve_only'
PYTEST_COLLECT_TIMEOUT_S: Final = 120
CARGO_LIST_TIMEOUT_S: Final = 1800
"""The bound of one `cargo test -- --list`, which compiles the crate first. The compile of the core with its tests took
440 s on a GitHub runner (4 cores, 16 GB with swap) and 527 s on a machine with 16 cores and other work. The bound is
about four times the first value: it only ends a build that hangs."""

# A TypeScript test is `test(`, `it(` or `seatTest(` at the start of a statement, with a title that is a string or a
# template literal. A template literal may hold `${...}` (a test made once per mode): its title is the static text up to
# the first `${`, and an entry id names that text.
_TS_TEST_TITLE_RE: Final = re.compile(
    r'(?:^|[;\n])\s*(?:await\s+)?(?:test|it|seatTest)\s*\(\s*'
    r'(?:"((?:[^"\\]|\\.)*)"|\'((?:[^\'\\]|\\.)*)\'|`((?:[^`\\]|\\.)*)`)',
)
TS_TEMPLATE_MARK: Final = '${'
TS_TEMPLATE_TITLE_ERROR: Final = 'unexpanded template test title'
TS_BUN_TEST_IMPORT: Final = 'from "bun:test"'



@dataclass(frozen=True, slots=True)
class UnresolvedEntry:
    cell: str
    client: str
    runner: str
    id: str
    reason: str


@dataclass(frozen=True, slots=True)
class ResolutionReport:
    checked_count: int
    skipped_missing_count: int
    unresolved: tuple[UnresolvedEntry, ...]
    by_runner_counts: dict[str, int]

    @property
    def ok(self) -> bool:
        return len(self.unresolved) == 0


def python_executable(repo_root: Path) -> str:
    """Choose the Python interpreter that has project test dependencies installed."""
    venv_python = repo_root / 'clients' / 'python' / '.venv' / 'bin' / 'python'
    if venv_python.is_file():
        return str(venv_python)
    return sys.executable


def _resolve_only_env(repo_root: Path, *, enable_pgbouncer_gate: bool = False) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in FORBIDDEN_ENV_VARS}
    env[TEST_DB_URL_ENV] = RESOLVE_ONLY_SENTINEL_URL
    env.pop(PGBOUNCER_GATE_ENV, None)
    env.pop(PGBOUNCER_TX_URL_ENV, None)
    if enable_pgbouncer_gate:
        env[PGBOUNCER_TX_URL_ENV] = RESOLVE_ONLY_SENTINEL_URL
        env[PGBOUNCER_GATE_ENV] = '1'
    existing_pp = env.get('PYTHONPATH', '')
    env['PYTHONPATH'] = f'{repo_root}:{existing_pp}' if existing_pp else str(repo_root)
    return env


def strip_js_comments(source: str) -> str:
    """Strip ``//`` and ``/* ... */`` comments while preserving string and template literals. Pure."""
    out: list[str] = []
    i = 0
    n = len(source)
    in_quote: str | None = None
    while i < n:
        ch = source[i]
        if in_quote is not None:
            out.append(ch)
            if ch == '\\' and i + 1 < n:
                out.append(source[i + 1])
                i += 2
                continue
            if ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ('"', "'", '`'):
            in_quote = ch
            out.append(ch)
            i += 1
            continue
        if ch == '/' and i + 1 < n and source[i + 1] == '/':
            i += 2
            while i < n and source[i] != '\n':
                i += 1
            continue
        if ch == '/' and i + 1 < n and source[i + 1] == '*':
            i += 2
            while i < n:
                if source[i] == '*' and i + 1 < n and source[i + 1] == '/':
                    i += 2
                    break
                if source[i] == '\n':
                    out.append('\n')
                i += 1
            continue
        out.append(ch)
        i += 1
    return ''.join(out)


def _unescape_js_literal(raw: str) -> str:
    return (
        raw.replace('\\"', '"')
        .replace("\\'", "'")
        .replace('\\n', '\n')
        .replace('\\t', '\t')
        .replace('\\\\', '\\')
    )


def parse_cargo_entry_id(entry_id: str) -> tuple[str, str]:
    """Parse ``"<crate> --exact <test_path>"`` into ``(crate, test_path)``. Pure."""
    parts = entry_id.split()
    if len(parts) != 3 or parts[1] != '--exact':
        raise ValueError(f'invalid cargo entry id: {entry_id!r}')
    return parts[0], parts[2]


def cargo_package_selector(crate: str, manifest: str | None) -> list[str]:
    """The ``cargo`` arguments that select the crate of a cargo entry: ``-p <crate>`` for a member of the root
    workspace, ``--manifest-path <Cargo.toml>`` for a crate outside it (``cargo_manifest``). Pure."""
    if manifest is None:
        return ['-p', crate]
    return ['--manifest-path', manifest]


def _harness_test_dirs(repo_root: Path) -> list[Path]:
    """Return existing Tier 1 and Tier 2 harness test directories under ``repo_root``."""
    candidates = [
        repo_root / 'faults' / 'tier1' / 'tests',
        repo_root / 'faults' / 'tier2' / 'tests',
    ]
    return [d for d in candidates if d.is_dir()]


def _extract_fault_row_markers(repo_root: Path) -> dict[str, set[str]]:
    """Map ``fault_row`` IDs (e.g. ``'L1'``, ``'L24'``) to repo-relative pytest node IDs via AST."""
    mapping: dict[str, set[str]] = defaultdict(set)
    for tests_dir in _harness_test_dirs(repo_root):
        for path in sorted(tests_dir.glob('test_*.py')):
            tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
            rel = path.relative_to(repo_root).as_posix()
            for node in ast.walk(tree):
                if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                for dec in node.decorator_list:
                    if not isinstance(dec, ast.Call):
                        continue
                    if not _is_fault_row_decorator(dec.func):
                        continue
                    if dec.args and isinstance(dec.args[0], ast.Constant) and isinstance(dec.args[0].value, str):
                        mapping[dec.args[0].value].add(f'{rel}::{node.name}')
    return dict(mapping)


def _is_fault_row_decorator(func: ast.expr) -> bool:
    if not isinstance(func, ast.Attribute) or func.attr != 'fault_row':
        return False
    parent = func.value
    return isinstance(parent, ast.Attribute) and parent.attr == 'mark'


def _run_pytest_collect(
    repo_root: Path,
    *,
    cwd: Path,
    extra_args: Sequence[str],
    targets: Sequence[str],
    node_prefix: str = '',
    enable_pgbouncer_gate: bool = False,
) -> Outcome[set[str], str]:
    """Run ``pytest --collect-only -q`` and return collected repo-relative node IDs."""
    py = python_executable(repo_root)
    cmd = [py, '-m', 'pytest', '--collect-only', '-q', '--no-header', *extra_args, *targets]
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=_resolve_only_env(repo_root, enable_pgbouncer_gate=enable_pgbouncer_gate),
            capture_output=True,
            text=True,
            timeout=PYTEST_COLLECT_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(f'pytest collection failed to launch ({cmd}): {exc}')

    if proc.returncode != 0:
        tail = (proc.stdout + '\n' + proc.stderr).strip()
        if len(tail) > 1200:
            tail = tail[-1200:]
        return Err(f'pytest --collect-only exited {proc.returncode}:\n{tail}')

    collected: set[str] = set()
    for line in proc.stdout.splitlines():
        stripped = line.strip()
        if '::' not in stripped:
            continue
        # Ignore summary lines or warning text that might contain '::'
        if stripped.startswith(('=', '-', 'ERROR', 'WARNING', 'SKIPPED')):
            continue
        collected.add(f'{node_prefix}{stripped}')
    return Ok(collected)


def _pytest_node_matches(target: str, collected: set[str]) -> bool:
    if target in collected:
        return True
    prefix = f'{target}['
    return any(node.startswith(prefix) for node in collected)


def _resolve_harness_rows(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
) -> list[UnresolvedEntry]:
    if not entries:
        return []
    row_markers = _extract_fault_row_markers(repo_root)
    collected_by_file: dict[str, Outcome[set[str], str]] = {}

    def _collect_file(rel_file: str) -> Outcome[set[str], str]:
        cached = collected_by_file.get(rel_file)
        if cached is not None:
            return cached
        res = _run_pytest_collect(
            repo_root,
            cwd=repo_root,
            extra_args=('-c', 'clients/python/pyproject.toml', '--rootdir', '.'),
            targets=(rel_file,),
        )
        collected_by_file[rel_file] = res
        return res

    failures: list[UnresolvedEntry] = []
    for entry in entries:
        mapped_nodes = row_markers.get(entry.id)
        if not mapped_nodes:
            failures.append(
                UnresolvedEntry(
                    cell=entry.cell,
                    client=entry.client.value,
                    runner=entry.runner.value,
                    id=entry.id,
                    reason=(
                        f'no @pytest.mark.fault_row({entry.id!r}) found under '
                        'faults/tier1/tests/ or faults/tier2/tests/'
                    ),
                ),
            )
            continue
        file_errors: list[str] = []
        matched = False
        for rel_file in sorted({node.split('::', 1)[0] for node in mapped_nodes}):
            file_nodes = {node for node in mapped_nodes if node.split('::', 1)[0] == rel_file}
            collected_res = _collect_file(rel_file)
            if isinstance(collected_res, Err):
                file_errors.append(f'{rel_file}: {collected_res.error}')
                continue
            if any(_pytest_node_matches(node, collected_res.value) for node in file_nodes):
                matched = True
        if not matched:
            if file_errors:
                reason = f'harness pytest collection failed: {"; ".join(file_errors)}'
            else:
                reason = (
                    f'@pytest.mark.fault_row({entry.id!r}) mapped to {sorted(mapped_nodes)}, '
                    'none of which were collected by pytest'
                )
            failures.append(
                UnresolvedEntry(
                    cell=entry.cell,
                    client=entry.client.value,
                    runner=entry.runner.value,
                    id=entry.id,
                    reason=reason,
                ),
            )
    return failures


def _collect_and_verify_pytest_group(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
    *,
    cwd: Path,
    extra_args: Sequence[str],
    targets: Sequence[str],
    node_prefix: str,
    enable_pgbouncer_gate: bool,
) -> list[UnresolvedEntry]:
    if not entries:
        return []
    res = _run_pytest_collect(
        repo_root,
        cwd=cwd,
        extra_args=extra_args,
        targets=targets,
        node_prefix=node_prefix,
        enable_pgbouncer_gate=enable_pgbouncer_gate,
    )
    if isinstance(res, Err):
        return [
            UnresolvedEntry(
                cell=entry.cell,
                client=entry.client.value,
                runner=entry.runner.value,
                id=entry.id,
                reason=res.error,
            )
            for entry in entries
        ]
    failures: list[UnresolvedEntry] = []
    for entry in entries:
        if not _pytest_node_matches(entry.id, res.value):
            failures.append(
                UnresolvedEntry(
                    cell=entry.cell,
                    client=entry.client.value,
                    runner=entry.runner.value,
                    id=entry.id,
                    reason='node id not collected by pytest --collect-only',
                ),
            )
    return failures


def _resolve_pytest_entries(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
) -> list[UnresolvedEntry]:
    if not entries:
        return []
    failures: list[UnresolvedEntry] = []
    client_default: list[ManifestEntry] = []
    client_default_files: set[str] = set()
    client_pgbouncer: list[ManifestEntry] = []
    client_pgbouncer_files: set[str] = set()
    root_entries: list[ManifestEntry] = []
    root_files: set[str] = set()

    for entry in entries:
        rel_file = entry.id.split('::', 1)[0]
        abs_file = repo_root / rel_file
        if not abs_file.is_file():
            failures.append(
                UnresolvedEntry(
                    cell=entry.cell,
                    client=entry.client.value,
                    runner=entry.runner.value,
                    id=entry.id,
                    reason=f'pytest test file not found: {rel_file}',
                ),
            )
            continue
        if rel_file.startswith('clients/python/'):
            target = rel_file.removeprefix('clients/python/')
            if Requirement.PGBOUNCER in entry.requires:
                client_pgbouncer.append(entry)
                client_pgbouncer_files.add(target)
            else:
                client_default.append(entry)
                client_default_files.add(target)
        else:
            root_entries.append(entry)
            root_files.add(rel_file)

    failures.extend(
        _collect_and_verify_pytest_group(
            repo_root,
            client_default,
            cwd=repo_root / 'clients' / 'python',
            extra_args=(),
            targets=sorted(client_default_files),
            node_prefix='clients/python/',
            enable_pgbouncer_gate=False,
        ),
    )
    failures.extend(
        _collect_and_verify_pytest_group(
            repo_root,
            client_pgbouncer,
            cwd=repo_root / 'clients' / 'python',
            extra_args=(),
            targets=sorted(client_pgbouncer_files),
            node_prefix='clients/python/',
            enable_pgbouncer_gate=True,
        ),
    )
    failures.extend(
        _collect_and_verify_pytest_group(
            repo_root,
            root_entries,
            cwd=repo_root,
            extra_args=('-c', 'clients/python/pyproject.toml', '--rootdir', '.'),
            targets=sorted(root_files),
            node_prefix='',
            enable_pgbouncer_gate=False,
        ),
    )

    return failures


def _cargo_list_tests(
    repo_root: Path,
    *,
    crate: str,
    features: tuple[str, ...],
    target: str | None,
    manifest: str | None = None,
) -> Outcome[set[str], str]:
    cmd: list[str] = ['cargo', 'test', *cargo_package_selector(crate, manifest)]
    if os.environ.get('HORSIES_CARGO_OFFLINE') == '1':
        cmd.append('--offline')
    if features:
        cmd.extend(['--features', ','.join(features)])
    if target == 'lib':
        cmd.append('--lib')
    elif target is not None:
        cmd.extend(['--test', target])
    cmd.extend(['--', '--list'])

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(repo_root),
            env={k: v for k, v in os.environ.items() if k not in FORBIDDEN_ENV_VARS},
            capture_output=True,
            text=True,
            timeout=CARGO_LIST_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Err(f'cargo test --list failed to launch ({cmd}): {exc}')

    if proc.returncode != 0:
        tail = (proc.stdout + '\n' + proc.stderr).strip()
        if len(tail) > 1200:
            tail = tail[-1200:]
        return Err(f'{" ".join(cmd)} exited {proc.returncode}:\n{tail}')

    discovered: set[str] = set()
    for line in proc.stdout.splitlines():
        if line.endswith(': test'):
            discovered.add(line[:-6].strip())
    return Ok(discovered)


def _resolve_cargo_entries(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
) -> list[UnresolvedEntry]:
    if not entries:
        return []
    groups: dict[tuple[str, tuple[str, ...], str | None, str | None], list[tuple[ManifestEntry, str]]] = defaultdict(list)
    for entry in entries:
        crate, test_path = parse_cargo_entry_id(entry.id)
        key = (crate, tuple(sorted(entry.cargo_features)), entry.cargo_target, entry.cargo_manifest)
        groups[key].append((entry, test_path))

    failures: list[UnresolvedEntry] = []
    for (crate, features, target, manifest), group in sorted(
        groups.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2] or '', kv[0][3] or '')
    ):
        discovered_res = _cargo_list_tests(
            repo_root,
            crate=crate,
            features=features,
            target=target,
            manifest=manifest,
        )
        if isinstance(discovered_res, Err):
            for entry, _ in group:
                failures.append(
                    UnresolvedEntry(
                        cell=entry.cell,
                        client=entry.client.value,
                        runner=entry.runner.value,
                        id=entry.id,
                        reason=discovered_res.error,
                    ),
                )
            continue
        discovered = discovered_res.value
        for entry, test_path in group:
            if test_path not in discovered:
                failures.append(
                    UnresolvedEntry(
                        cell=entry.cell,
                        client=entry.client.value,
                        runner=entry.runner.value,
                        id=entry.id,
                        reason=(
                            f'cargo test {test_path!r} not found in crate={crate!r} '
                            f'target={target!r} features={list(features)} manifest={manifest!r}'
                        ),
                    ),
                )
    return failures


_TS_TEMPLATE_HOLE_RE: Final = re.compile(r'\$\{[^}]*\}')


def ts_title_pattern(title: str) -> str:
    """The regular expression text that matches the name of a TypeScript test of ``title``: the text as it is, where a
    ``${...}`` hole of a template title matches anything. Pure."""
    return '.*'.join(re.escape(part) for part in _TS_TEMPLATE_HOLE_RE.split(title))


def _extract_regex_titles(path: Path, pattern: re.Pattern[str]) -> set[str]:
    """The titles that ``pattern`` finds in the TypeScript file ``path`` (comments stripped). A template title is kept
    as written (an entry may name it with its ``${...}`` holes) and also as its static text before the first hole,
    without a trailing ` [` (a test made once per mode). Pure but for the read."""
    text = strip_js_comments(path.read_text(encoding='utf-8'))
    titles: set[str] = set()
    for match in pattern.finditer(text):
        raw = next((group for group in match.groups() if group is not None), None)
        if raw is None:
            continue
        title = _unescape_js_literal(raw)
        titles.add(title)
        if TS_TEMPLATE_MARK in title:
            titles.add(title.split(TS_TEMPLATE_MARK, 1)[0].rstrip(' ['))
    titles.discard('')
    return titles


def _ts_title_matches(title: str, source_titles: set[str]) -> bool:
    """Whether an expanded manifest ``title`` matches any extracted static title, static prefix, or template pattern."""
    if title in source_titles:
        return True
    return any(
        TS_TEMPLATE_MARK in candidate
        and re.fullmatch(ts_title_pattern(candidate), title) is not None
        for candidate in source_titles
    )


def _resolve_ts_entries(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
) -> list[UnresolvedEntry]:
    """Resolve ``ts-e2e`` and ``ts-unit`` entries: the id is ``<repo-relative test file>::<test title>``."""
    cached_titles: dict[str, set[str]] = {}
    failures: list[UnresolvedEntry] = []
    for entry in entries:
        rel_file, title = entry.id.split('::', 1)
        abs_file = repo_root / rel_file
        reason: str | None = None
        if TS_TEMPLATE_MARK in title:
            reason = (
                f'{TS_TEMPLATE_TITLE_ERROR}: test title {title!r} contains '
                f'{TS_TEMPLATE_MARK!r}; store each expanded title as its own entry'
            )
        elif not abs_file.is_file():
            reason = f'TypeScript test file not found: {rel_file}'
        else:
            if rel_file not in cached_titles:
                cached_titles[rel_file] = _extract_regex_titles(abs_file, _TS_TEST_TITLE_RE)
            if not _ts_title_matches(title, cached_titles[rel_file]):
                reason = f'test title {title!r} not found in {rel_file}'
        if reason is not None:
            failures.append(
                UnresolvedEntry(
                    cell=entry.cell,
                    client=entry.client.value,
                    runner=entry.runner.value,
                    id=entry.id,
                    reason=reason,
                ),
            )
    return failures


def resolve_entries(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
) -> ResolutionReport:
    """Resolve every runnable entry without executing any test or touching any database."""
    by_runner: dict[RunnerKind, list[ManifestEntry]] = defaultdict(list)
    for entry in entries:
        by_runner[entry.runner].append(entry)

    failures: list[UnresolvedEntry] = []
    checked = 0
    skipped_missing = 0
    counts: Counter[str] = Counter()

    for runner in RunnerKind:
        group = by_runner.get(runner, [])
        if not group:
            continue
        counts[runner.value] = len(group)
        match runner:
            case RunnerKind.HARNESS_ROW:
                checked += len(group)
                failures.extend(_resolve_harness_rows(repo_root, group))
            case RunnerKind.PYTEST:
                checked += len(group)
                failures.extend(_resolve_pytest_entries(repo_root, group))
            case RunnerKind.CARGO:
                checked += len(group)
                failures.extend(_resolve_cargo_entries(repo_root, group))
            case RunnerKind.TS_E2E:
                checked += len(group)
                failures.extend(_resolve_ts_entries(repo_root, group))
            case RunnerKind.TS_UNIT:
                checked += len(group)
                failures.extend(_resolve_ts_entries(repo_root, group))
            case RunnerKind.MISSING:
                skipped_missing += len(group)
            case _ as unreachable:
                assert_never(unreachable)

    return ResolutionReport(
        checked_count=checked,
        skipped_missing_count=skipped_missing,
        unresolved=tuple(failures),
        by_runner_counts=dict(sorted(counts.items())),
    )
