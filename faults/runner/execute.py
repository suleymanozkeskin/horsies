"""Host capability detection and execution dispatcher for ``faults/run``."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, assert_never

from faults.runner.cargo_names import parse_cargo_entry_id
from faults.runner.model import (
    EntryResult,
    ManifestEntry,
    Requirement,
    RunnerKind,
    Verdict,
)
from faults.runner.resolve import (
    TS_BUN_TEST_IMPORT,
    _extract_fault_row_markers,
    cargo_package_selector,
    python_executable,
    ts_title_pattern,
)
from faults.runner.safety import (
    NATIVE_ADDON_PATH_ENV,
    SafetyConfig,
    sanitized_subprocess_env,
)

PYTEST_EXEC_TIMEOUT_S: Final = 900
CARGO_EXEC_TIMEOUT_S: Final = 900
TS_E2E_EXEC_TIMEOUT_S: Final = 1800
TS_UNIT_EXEC_TIMEOUT_S: Final = 300
TS_BUN_TEST_TIMEOUT_MS: Final = 600_000
"""The time that `bun test` gives one test (its default is 5 s: a test of a call that waits for `give_up_after` needs more). Below
the 1800 s of a whole entry."""
TS_BUN_PRELOADS: Final[Mapping[str, str]] = {
    'tests/e2e/spec_programs_live.test.ts': './tests/support/spec_programs_preload.ts',
}
"""The test files that Bun runs only behind a preload: it lets the programs of ``spec/programs`` find the client."""
HARNESS_EXEC_TIMEOUT_S: Final = 2400
PYTEST_EXIT_TESTS_FAILED: Final = 1
"""The exit code of a pytest run that ran its tests and had at least one failure (2 to 5 name other ends)."""
PASSING_VERDICTS: Final = frozenset({Verdict.GREEN, Verdict.AMBER})

type RowOutcome = tuple[Verdict, float, str, str | None]
"""The verdict, the duration in seconds, the summary and the documentation reference of one row."""

_CARGO_RESULT_RE: Final = re.compile(
    r'test result:\s+(ok|FAILED)\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored',
)
_PYTEST_SUMMARY_RE: Final = re.compile(
    r'(\d+)\s+(passed|failed|skipped|xfailed|xpassed|deselected|error|errors)\b',
)
_BUN_COUNT_RE: Final = re.compile(r'^\s*(\d+)\s+(pass|fail|skip|todo)\b', re.MULTILINE)
_BUN_ZERO_MATCH_RE: Final = re.compile(r'matched\s+0\s+tests\b', re.IGNORECASE)
_NODE_COUNT_RE: Final = re.compile(
    r'^\s*ℹ\s+(tests|pass|fail|cancelled|skipped|todo)\s+(\d+)\s*$',
    re.MULTILINE,
)


@dataclass(frozen=True, slots=True)
class HostCapabilities:
    """Capabilities detected on the current host for deciding runnable vs NOT_EXERCISED."""

    has_postgres_createdb: bool
    has_pgbouncer: bool
    has_docker_toxiproxy: bool
    profile: str
    has_virt: bool
    has_scale: bool
    has_native_addon: bool
    has_bun: bool
    has_cargo: bool
    has_docker_tier2: bool = False


def _docker_stack_available(repo_root: Path, env: Mapping[str, str]) -> bool:
    if env.get('PERENNIAL_FAULTS_DOCKER_AVAILABLE') == '1':
        return True
    if shutil.which('docker') is None:
        return False
    if not (Path('/var/run/docker.sock').exists() or bool(env.get('DOCKER_HOST', '').strip())):
        return False
    dist_dir = repo_root / 'faults' / 'tier1' / 'dist'
    if dist_dir.is_dir() and any(dist_dir.glob('perennial_engine-*.whl')):
        return True
    probe = subprocess.run(
        ['docker', 'image', 'inspect', 'perennial-fault-tier1:local'],
        capture_output=True,
        check=False,
        timeout=10,
    )
    return probe.returncode == 0


def _docker_tier2_stack_available(repo_root: Path, env: Mapping[str, str]) -> bool:
    if env.get('PERENNIAL_FAULTS_DOCKER_TIER2_AVAILABLE') == '1':
        return True
    if not (repo_root / 'faults' / 'tier2' / 'compose.yaml').is_file():
        return False
    return _docker_stack_available(repo_root, env)


def detect_host_capabilities(
    repo_root: Path,
    *,
    env: Mapping[str, str],
    safety: SafetyConfig,
    profile: str,
) -> HostCapabilities:
    """Probe the current host's environment and binaries."""
    addon_path = env.get(NATIVE_ADDON_PATH_ENV, '').strip()
    has_addon = (bool(addon_path) and Path(addon_path).is_file()) or (
        env.get('PERENNIAL_E2E_ENTRY', '').strip() == 'package'
    )

    return HostCapabilities(
        has_postgres_createdb=safety.test_database_url is not None,
        has_pgbouncer=safety.pgbouncer_transaction_url is not None,
        has_docker_toxiproxy=_docker_stack_available(repo_root, env),
        has_docker_tier2=_docker_tier2_stack_available(repo_root, env),
        profile=profile,
        has_virt=env.get('PERENNIAL_FAULTS_VIRT', '').strip() == '1',
        has_scale=env.get('PERENNIAL_FAULTS_SCALE', '').strip() == '1',
        has_native_addon=has_addon,
        has_bun=shutil.which('bun') is not None,
        has_cargo=shutil.which('cargo') is not None,
    )


def missing_requirements_for(
    entry: ManifestEntry,
    caps: HostCapabilities,
) -> tuple[str, ...]:
    """Return missing requirement names for ``entry`` on ``caps`` (empty if runnable). Pure."""
    if entry.runner is RunnerKind.MISSING:
        return ('unbuilt',)

    missing: list[str] = []
    for req in entry.requires:
        match req:
            case Requirement.POSTGRES_CREATEDB:
                if not caps.has_postgres_createdb:
                    missing.append(req.value)
            case Requirement.PGBOUNCER:
                if not caps.has_pgbouncer:
                    missing.append(req.value)
            case Requirement.DOCKER_TOXIPROXY:
                if not caps.has_docker_toxiproxy:
                    missing.append(req.value)
            case Requirement.DOCKER_TIER2:
                if not caps.has_docker_tier2:
                    missing.append(req.value)
            case Requirement.PROFILE_DEFAULT_BOUNDS:
                if caps.profile != 'default-bounds':
                    missing.append(req.value)
            case Requirement.VIRT:
                if not caps.has_virt:
                    missing.append(req.value)
            case Requirement.SCALE:
                if not caps.has_scale:
                    missing.append(req.value)
            case Requirement.NATIVE_ADDON:
                if not caps.has_native_addon:
                    missing.append(req.value)
            case _ as unreachable:
                assert_never(unreachable)

    match entry.runner:
        case RunnerKind.CARGO:
            if not caps.has_cargo:
                missing.append('cargo-bin')
        case RunnerKind.TS_E2E | RunnerKind.TS_UNIT:
            if not caps.has_bun:
                missing.append('bun-bin')
        case RunnerKind.PYTEST | RunnerKind.HARNESS_ROW | RunnerKind.MISSING:
            pass
        case _ as unreachable:
            assert_never(unreachable)

    return tuple(missing)


def _tail(text: str, limit: int = 400) -> str:
    compact = ' '.join(text.strip().split())
    if len(compact) <= limit:
        return compact
    return f'...{compact[-limit:]}'


def _classify_pytest_output(returncode: int, output: str) -> tuple[Verdict, str]:
    counts: dict[str, int] = {}
    for num_s, kind in _PYTEST_SUMMARY_RE.findall(output):
        key = 'error' if kind == 'errors' else kind
        counts[key] = counts.get(key, 0) + int(num_s)

    passed = counts.get('passed', 0)
    failed = counts.get('failed', 0)
    skipped = counts.get('skipped', 0)
    xfailed = counts.get('xfailed', 0)
    xpassed = counts.get('xpassed', 0)
    deselected = counts.get('deselected', 0)
    errors = counts.get('error', 0)

    if returncode == 0:
        if passed > 0 and failed == 0 and errors == 0:
            return Verdict.GREEN, f'pytest passed ({passed} passed)'
        return (
            Verdict.NOT_EXERCISED,
            f'pytest ran 0 passing tests (passed={passed}, skipped={skipped}, '
            f'xfailed={xfailed}, xpassed={xpassed}, deselected={deselected}): {_tail(output)}',
        )
    if returncode == 5 and deselected > 0 and errors == 0:
        return (
            Verdict.NOT_EXERCISED,
            f'pytest deselected all tests (deselected={deselected}, 0 passed): {_tail(output)}',
        )
    if returncode in (2, 3, 4, 5) or (errors > 0 and failed == 0):
        return Verdict.SETUP_FAILED, f'pytest setup/collection error (exit {returncode}): {_tail(output)}'
    return Verdict.RED, f'pytest failed (exit {returncode}, failed={failed}, errors={errors}): {_tail(output)}'


def _bun_title_passed(output: str, expected_title: str) -> bool:
    # Bun prints `✓ ...` on a terminal and `(pass) ...` on a pipe; a test made once per mode ends in ` [mode]`, and the
    # time of the test follows as ` [123.45ms]`.
    pattern = re.compile(
        rf'^\s*(?:[✓✔]|\(pass\))\s+(?:.*>\s+)?{ts_title_pattern(expected_title)}(?:\s+\[[^\]]+\]){{0,2}}\s*$',
        re.MULTILINE,
    )
    return pattern.search(output) is not None


def _node_title_passed(output: str, expected_title: str) -> bool:
    pattern = re.compile(
        rf'^\s*[✔✓]\s+{ts_title_pattern(expected_title)}(?:\s+\[[^\]]+\])?\s+\([^)]+\)\s*$',
        re.MULTILINE,
    )
    return pattern.search(output) is not None


def _classify_bun_test_output(
    returncode: int,
    output: str,
    *,
    expected_title: str,
    label: str,
) -> tuple[Verdict, str]:
    if _BUN_ZERO_MATCH_RE.search(output):
        return (
            Verdict.NOT_EXERCISED,
            f'{label} matched 0 tests for title {expected_title!r}: {_tail(output)}',
        )
    counts: dict[str, int] = {}
    for num_s, kind in _BUN_COUNT_RE.findall(output):
        counts[kind] = counts.get(kind, 0) + int(num_s)

    passed = counts.get('pass', 0)
    failed = counts.get('fail', 0)
    skipped = counts.get('skip', 0)
    todo = counts.get('todo', 0)

    if returncode == 0:
        if passed > 0 and failed == 0 and _bun_title_passed(output, expected_title):
            return Verdict.GREEN, f'{label} passed ({passed} pass)'
        return (
            Verdict.NOT_EXERCISED,
            f'{label} did not execute passing title {expected_title!r} '
            f'(pass={passed}, skip={skipped}, todo={todo}): {_tail(output)}',
        )
    if returncode == 2:
        return Verdict.SETUP_FAILED, f'{label} setup/usage error (exit 2): {_tail(output)}'
    if failed > 0:
        return Verdict.RED, f'{label} failed (fail={failed}, pass={passed}): {_tail(output)}'
    return Verdict.SETUP_FAILED, f'{label} exited {returncode} with 0 recorded failures: {_tail(output)}'


def _classify_ts_output(
    returncode: int,
    output: str,
    *,
    runtime: str,
    expected_title: str,
    label: str,
) -> tuple[Verdict, str]:
    if runtime == 'bun':
        return _classify_bun_test_output(
            returncode,
            output,
            expected_title=expected_title,
            label=label,
        )

    counts: dict[str, int] = {}
    for kind, num_s in _NODE_COUNT_RE.findall(output):
        counts[kind] = counts.get(kind, 0) + int(num_s)

    passed = counts.get('pass', 0)
    failed = counts.get('fail', 0)
    skipped = counts.get('skipped', 0)
    todo = counts.get('todo', 0)
    cancelled = counts.get('cancelled', 0)

    if returncode == 2:
        return Verdict.SETUP_FAILED, f'{label} setup/usage error (exit 2): {_tail(output)}'
    if returncode == 0:
        if passed > 0 and failed == 0 and _node_title_passed(output, expected_title):
            return Verdict.GREEN, f'{label} passed ({expected_title!r})'
        return (
            Verdict.NOT_EXERCISED,
            f'{label} did not run passing test {expected_title!r} '
            f'(pass={passed}, skipped={skipped}, todo={todo}, cancelled={cancelled}): {_tail(output)}',
        )
    if failed > 0:
        return Verdict.RED, f'{label} failed (fail={failed}, pass={passed}): {_tail(output)}'
    return Verdict.SETUP_FAILED, f'{label} exited {returncode} with 0 recorded failures: {_tail(output)}'


def _classify_cargo_output(returncode: int, output: str) -> tuple[Verdict, str]:
    matches = list(_CARGO_RESULT_RE.finditer(output))
    if not matches:
        return Verdict.SETUP_FAILED, f'cargo exited {returncode} before running test: {_tail(output)}'
    passed = sum(int(m.group(2)) for m in matches)
    failed = sum(int(m.group(3)) for m in matches)
    ignored = sum(int(m.group(4)) for m in matches)
    if returncode == 0:
        if passed == 0 and ignored > 0:
            return Verdict.NOT_EXERCISED, f'cargo test ignored ({ignored} ignored, 0 passed)'
        if passed == 0:
            return Verdict.SETUP_FAILED, f'cargo ran 0 tests: {_tail(output)}'
        return Verdict.GREEN, f'cargo test passed ({passed} passed)'
    if failed > 0:
        return Verdict.RED, f'cargo test failed (failed={failed}, passed={passed}): {_tail(output)}'
    return Verdict.SETUP_FAILED, f'cargo exited {returncode}: {_tail(output)}'


def _printed_before(exc: OSError | subprocess.TimeoutExpired) -> str:
    """What a test had printed when its time limit ended it. On POSIX `subprocess` gives these parts as bytes."""
    parts = (exc.stdout, exc.stderr) if isinstance(exc, subprocess.TimeoutExpired) else ()
    return '\n'.join(part.decode('utf-8', 'replace') if isinstance(part, bytes) else part for part in parts if part)


def _run_pytest_entry(
    repo_root: Path,
    entry: ManifestEntry,
    *,
    env: dict[str, str],
) -> EntryResult:
    py = python_executable(repo_root)
    rel_file = entry.id.split('::', 1)[0]
    if rel_file.startswith('clients/python/'):
        cwd = repo_root / 'clients' / 'python'
        node = entry.id.removeprefix('clients/python/')
        cmd = [py, '-m', 'pytest', node, '-q', '--tb=short']
    else:
        cwd = repo_root
        cmd = [py, '-m', 'pytest', '-c', 'clients/python/pyproject.toml', '--rootdir', '.', entry.id, '-q', '--tb=short']

    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=PYTEST_EXEC_TIMEOUT_S,
            check=False,
        )
        output = proc.stdout + '\n' + proc.stderr
        verdict, detail = _classify_pytest_output(proc.returncode, output)
    except (OSError, subprocess.TimeoutExpired) as exc:
        output = _printed_before(exc)
        verdict = Verdict.SETUP_FAILED
        detail = f'pytest failed to finish: {exc}'
    elapsed = time.monotonic() - started

    return EntryResult(
        cell=entry.cell,
        guarantee=entry.guarantee,
        client=entry.client,
        runner=entry.runner,
        id=entry.id,
        kind=entry.kind,
        verdict=verdict,
        duration_s=round(elapsed, 3),
        detail=detail,
        output=output,
    )


def _run_cargo_entry(
    repo_root: Path,
    entry: ManifestEntry,
    *,
    env: dict[str, str],
) -> EntryResult:
    crate, test_path = parse_cargo_entry_id(entry.id)
    cmd: list[str] = ['cargo', 'test', *cargo_package_selector(crate, entry.cargo_manifest)]
    if env.get('PERENNIAL_CARGO_OFFLINE') == '1':
        cmd.append('--offline')
    if entry.cargo_features:
        cmd.extend(['--features', ','.join(entry.cargo_features)])
    if entry.cargo_target == 'lib':
        cmd.append('--lib')
    elif entry.cargo_target is not None:
        cmd.extend(['--test', entry.cargo_target])
    cmd.extend(['--', '--exact', test_path])

    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=CARGO_EXEC_TIMEOUT_S,
            check=False,
        )
        output = proc.stdout + '\n' + proc.stderr
        verdict, detail = _classify_cargo_output(proc.returncode, output)
    except (OSError, subprocess.TimeoutExpired) as exc:
        output = _printed_before(exc)
        verdict = Verdict.SETUP_FAILED
        detail = f'cargo test failed to finish: {exc}'
    elapsed = time.monotonic() - started

    return EntryResult(
        cell=entry.cell,
        guarantee=entry.guarantee,
        client=entry.client,
        runner=entry.runner,
        id=entry.id,
        kind=entry.kind,
        verdict=verdict,
        duration_s=round(elapsed, 3),
        detail=detail,
        output=output,
    )


def _ts_test_command(runtime: str, ts_rel: str, title: str) -> list[str]:
    """The command that runs the one TypeScript test ``title`` of ``ts_rel`` (relative to ``clients/typescript``) on
    ``runtime``. The title may end in a ``[mode]`` suffix that a test made once per mode adds. Pure."""
    name = rf'(?:^| ){ts_title_pattern(title)}(?: \[[^\]]*\])?$'
    match runtime:
        case 'bun':
            preload = TS_BUN_PRELOADS.get(ts_rel)
            before = [] if preload is None else ['--preload', preload]
            return ['bun', 'test', *before, ts_rel, '--timeout', str(TS_BUN_TEST_TIMEOUT_MS), '-t', name]
        case 'node':
            return [
                'node',
                '--import',
                './tests/support/dev_addon_preload.ts',
                '--test',
                f'--test-name-pattern={name}',
                ts_rel,
            ]
        case _:
            raise ValueError(f'unknown TypeScript runtime: {runtime!r}')


def _run_ts_entry(
    repo_root: Path,
    entry: ManifestEntry,
    *,
    runtime: str,
    timeout_s: int,
    env: dict[str, str],
) -> EntryResult:
    """Run one ``ts-e2e`` or ``ts-unit`` entry (id ``<file>::<title>``) on ``runtime`` (``bun`` or ``node``). A file
    that imports ``bun:test`` cannot run on Node: that entry is ``NOT_EXERCISED`` there."""
    rel_file, title = entry.id.split('::', 1)
    ts_rel = rel_file.removeprefix('clients/typescript/')
    label = f'{entry.runner.value} {ts_rel!r} ({runtime})'
    started = time.monotonic()
    if runtime == 'node' and TS_BUN_TEST_IMPORT in (repo_root / rel_file).read_text(encoding='utf-8'):
        verdict = Verdict.NOT_EXERCISED
        detail = f'{label}: the file imports bun:test, which Node cannot run'
        output = ''
    else:
        try:
            proc = subprocess.run(
                _ts_test_command(runtime, ts_rel, title),
                cwd=str(repo_root / 'clients' / 'typescript'),
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                check=False,
            )
            output = proc.stdout + '\n' + proc.stderr
            verdict, detail = _classify_ts_output(
                proc.returncode,
                output,
                runtime=runtime,
                expected_title=title,
                label=label,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            output = _printed_before(exc)
            verdict = Verdict.SETUP_FAILED
            detail = f'{label} failed to finish: {exc}'
    return EntryResult(
        cell=entry.cell,
        guarantee=entry.guarantee,
        client=entry.client,
        runner=entry.runner,
        id=entry.id,
        kind=entry.kind,
        verdict=verdict,
        duration_s=round(time.monotonic() - started, 3),
        detail=detail,
        output=output,
    )


def parse_harness_report_rows(
    payload: Mapping[str, object],
) -> dict[str, tuple[Verdict, float, str, str | None]]:
    """Parse ``faults/tier1/out/report.json`` rows into ``row_id -> (verdict, dur, summary, doc_ref)``. Pure."""
    parsed: dict[str, tuple[Verdict, float, str, str | None]] = {}
    rows = payload.get('rows')
    if not isinstance(rows, list):
        return parsed
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        rid = str(row.get('row', '')).strip()
        if not rid:
            continue
        try:
            verdict = Verdict(str(row.get('verdict', 'SETUP_FAILED')))
        except ValueError:
            verdict = Verdict.SETUP_FAILED
        raw_dur = row.get('duration_s', 0.0)
        dur = float(raw_dur) if isinstance(raw_dur, (int, float)) else 0.0
        summary = str(row.get('summary', ''))
        doc_ref = row.get('doc_limit_ref')
        parsed[rid] = (verdict, dur, summary, str(doc_ref) if doc_ref else None)
    return parsed


def parse_failed_row_tests(payload: Mapping[str, object]) -> dict[str, str]:
    """``row_id -> "phase: reason"`` of each row whose own test failed in pytest. Pure."""
    failed: dict[str, str] = {}
    entries = payload.get('failed_tests')
    if not isinstance(entries, list):
        return failed
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        cause = f'{entry.get("phase")}: {entry.get("reason")}'
        row = str(entry.get('row', ''))
        failed[row] = f'{failed[row]}; {cause}' if row in failed else cause
    return failed


def rows_after_exit(
    outcomes: Mapping[str, RowOutcome],
    failed_tests: Mapping[str, str],
    *,
    exit_code: int,
    exit_note: str,
) -> dict[str, RowOutcome]:
    """Take a passing verdict away from each row that the exit code of the test run puts in doubt. Pure.

    - Exit 0: no row is in doubt.
    - Exit 1 (tests failed) with failed tests named in the report: the rows of those tests are in doubt.
    - Any other exit code, or exit 1 that no named test explains: every row is in doubt.

    A row in doubt with a passing verdict becomes ``INCONCLUSIVE``. A row that did not pass keeps its verdict.
    """
    if exit_code == 0:
        return dict(outcomes)
    doubts: Mapping[str, str] = (
        {row: f'its test failed in {cause}' for row, cause in failed_tests.items()}
        if exit_code == PYTEST_EXIT_TESTS_FAILED and failed_tests
        else dict.fromkeys(outcomes, exit_note)
    )
    settled: dict[str, RowOutcome] = {}
    for row, (verdict, duration_s, summary, doc_ref) in outcomes.items():
        if row in doubts and verdict in PASSING_VERDICTS:
            settled[row] = (Verdict.INCONCLUSIVE, duration_s, f'{summary} | {doubts[row]}', doc_ref)
        else:
            settled[row] = (verdict, duration_s, summary, doc_ref)
    return settled


def _harness_row_pytest_targets(
    row_markers: Mapping[str, set[str]],
    unique_rows: Sequence[str],
) -> tuple[list[str], set[str]]:
    """Map selected manifest row IDs to container pytest node IDs (and missing IDs). Pure."""
    test_nodes: list[str] = []
    missing_rows: set[str] = set()
    for row_id in unique_rows:
        nodes = row_markers.get(row_id)
        if not nodes:
            missing_rows.add(row_id)
            continue
        for node in sorted(nodes):
            container_node = f'/workspace/{node}'
            if container_node not in test_nodes:
                test_nodes.append(container_node)
    return test_nodes, missing_rows


def _run_harness_rows_batch(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
    *,
    env: dict[str, str],
    profile: str,
    run_id: str,
) -> dict[str, tuple[Verdict, float, str, str | None]]:
    """Run all selected Tier 1 harness rows in one isolated Compose lifecycle."""
    row_markers = _extract_fault_row_markers(repo_root)
    unique_rows = sorted({e.id for e in entries})
    test_nodes, missing_rows = _harness_row_pytest_targets(row_markers, unique_rows)

    outcomes: dict[str, tuple[Verdict, float, str, str | None]] = {
        row_id: (Verdict.SETUP_FAILED, 0.0, f'row {row_id!r} has no @pytest.mark.fault_row test', None)
        for row_id in missing_rows
    }
    if not test_nodes:
        return outcomes

    compose_file = repo_root / 'faults' / 'tier1' / 'compose.yaml'
    host_out_dir = repo_root / 'faults' / 'tier1' / 'out' / run_id
    host_out_dir.mkdir(parents=True, exist_ok=True)

    compose_env = dict(env)
    compose_env['FAULT_COMPOSE_PROJECT'] = f'perennial-faults-{run_id}'
    compose_env['FAULT_PROFILE'] = profile

    base_cmd = ['docker', 'compose', '-f', str(compose_file)]
    started = time.monotonic()
    setup_error: str | None = None
    try:
        dist_dir = repo_root / 'faults' / 'tier1' / 'dist'
        build_services: list[str] = []
        create_services: list[str] = [
            'worker',
            'reaper',
            'worker-direct',
            'worker-oom',
            'client-direct',
            'web-python',
        ]
        if dist_dir.is_dir() and any(dist_dir.glob('perennial_engine-*.whl')):
            build_services.append('worker')
        if (dist_dir / 'rust' / 'perennial-fault-rust').is_file():
            build_services.append('worker-rust')
            create_services.extend(
                ['worker-rust', 'reaper-rust', 'client-rust', 'web-rust'],
            )
        if (dist_dir / 'ts' / 'perennial.linux-x64-gnu.node').is_file():
            build_services.append('worker-ts')
            create_services.extend(
                ['worker-ts', 'reaper-ts', 'client-ts', 'web-ts'],
            )

        if build_services:
            build = subprocess.run(
                [*base_cmd, 'build', *build_services],
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
            if build.returncode != 0:
                setup_error = f'compose build failed: {_tail(build.stdout + build.stderr)}'

        if setup_error is None:
            up = subprocess.run(
                [*base_cmd, 'up', '-d', 'postgres', 'toxiproxy'],
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=180,
                check=False,
            )
            if up.returncode != 0:
                setup_error = f'compose up failed: {_tail(up.stdout + up.stderr)}'

        if setup_error is None:
            create = subprocess.run(
                [*base_cmd, 'create', *create_services],
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            if create.returncode != 0:
                setup_error = f'compose create failed: {_tail(create.stdout + create.stderr)}'

        if setup_error is None:
            run_cmd = [
                *base_cmd,
                'run',
                '--rm',
                '-e',
                f'FAULT_REPORT_DIR=/fault-out/{run_id}',
                '-e',
                f'FAULT_PROFILE={profile}',
                'runner',
                'python',
                '-m',
                'pytest',
                '-c',
                '/workspace/faults/tier1/pytest.ini',
                '-v',
                '--tb=short',
                *test_nodes,
            ]
            run_proc = subprocess.run(
                run_cmd,
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=HARNESS_EXEC_TIMEOUT_S,
                check=False,
            )
            report_json = host_out_dir / 'report.json'
            if report_json.is_file():
                data = json.loads(report_json.read_text(encoding='utf-8'))
                if isinstance(data, dict):
                    outcomes.update(
                        rows_after_exit(
                            parse_harness_report_rows(data),
                            parse_failed_row_tests(data),
                            exit_code=run_proc.returncode,
                            exit_note=(
                                f'harness runner exited {run_proc.returncode}: '
                                f'{_tail(run_proc.stdout + run_proc.stderr)}'
                            ),
                        ),
                    )
            elif run_proc.returncode != 0:
                setup_error = f'harness runner exited {run_proc.returncode} with no report.json: {_tail(run_proc.stdout + run_proc.stderr)}'
    except (OSError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
        setup_error = f'harness execution error: {exc}'
    finally:
        subprocess.run(
            [*base_cmd, 'down', '-v', '--remove-orphans'],
            cwd=str(repo_root),
            env=compose_env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )

    elapsed = round(time.monotonic() - started, 3)
    for row_id in unique_rows:
        if row_id not in outcomes:
            reason = setup_error or 'row produced no record in harness report.json'
            outcomes[row_id] = (Verdict.SETUP_FAILED, elapsed, reason, None)
    return outcomes


def _split_harness_entries_by_tier(
    entries: Sequence[ManifestEntry],
) -> tuple[list[ManifestEntry], list[ManifestEntry]]:
    """Split runnable ``HARNESS_ROW`` entries into ``(tier1_entries, tier2_entries)``. Pure."""
    tier1: list[ManifestEntry] = []
    tier2: list[ManifestEntry] = []
    for entry in entries:
        if Requirement.DOCKER_TIER2 in entry.requires:
            tier2.append(entry)
        else:
            tier1.append(entry)
    return tier1, tier2


TIER2_BUILD_TIMEOUT_S: Final = 600
TIER2_UP_TIMEOUT_S: Final = 180
TIER2_CREATE_TIMEOUT_S: Final = 120
TIER2_DOWN_TIMEOUT_S: Final = 120
TIER2_FAKETIME_TEST_FILES: Final = frozenset(
    {
        'faults/tier2/tests/test_l8_clock_skew.py',
        'faults/tier2/tests/test_l12_partition_lapse.py',
        'faults/tier2/tests/test_l19_db_clock_forward.py',
        'faults/tier2/tests/test_l42_db_clock_backward.py',
        'faults/tier2/tests/test_partition_lifetimes.py',
    },
)


def _build_tier1_base_image(
    repo_root: Path, env: Mapping[str, str]
) -> subprocess.CompletedProcess[str]:
    """Build the Tier 1 fault image that the Tier 2 image extends."""
    return subprocess.run(
        [
            'docker',
            'build',
            '-f',
            str(repo_root / 'faults' / 'tier1' / 'Dockerfile'),
            '-t',
            'perennial-fault-tier1:local',
            str(repo_root / 'faults'),
        ],
        cwd=str(repo_root),
        env=dict(env),
        capture_output=True,
        text=True,
        timeout=TIER2_BUILD_TIMEOUT_S,
        check=False,
    )


def _run_tier2_harness_rows_batch(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
    *,
    env: dict[str, str],
    profile: str,
    run_id: str,
) -> dict[str, tuple[Verdict, float, str, str | None]]:
    """Run all selected Tier 2 harness rows in one isolated multi-node Compose lifecycle."""
    row_markers = _extract_fault_row_markers(repo_root)
    unique_rows = sorted({e.id for e in entries})
    test_nodes, missing_rows = _harness_row_pytest_targets(row_markers, unique_rows)

    outcomes: dict[str, tuple[Verdict, float, str, str | None]] = {
        row_id: (Verdict.SETUP_FAILED, 0.0, f'row {row_id!r} has no @pytest.mark.fault_row test', None)
        for row_id in missing_rows
    }
    if not test_nodes:
        return outcomes

    compose_file = repo_root / 'faults' / 'tier2' / 'compose.yaml'
    host_out_dir = repo_root / 'faults' / 'tier2' / 'out' / run_id
    host_out_dir.mkdir(parents=True, exist_ok=True)

    compose_env = dict(env)
    compose_env['FAULT_COMPOSE_PROJECT'] = f'perennial-faults-t2-{run_id}'
    compose_env['FAULT_PROFILE'] = profile

    base_cmd = ['docker', 'compose', '-f', str(compose_file)]
    started = time.monotonic()
    setup_error: str | None = None
    runner_error: str | None = None
    teardown_error: str | None = None
    try:
        needs_faketime = any(
            node.removeprefix('/workspace/').split('::', 1)[0] in TIER2_FAKETIME_TEST_FILES
            for node in test_nodes
        )
        svc_proc = subprocess.run(
            [*base_cmd, 'config', '--services'],
            cwd=str(repo_root),
            env=compose_env,
            capture_output=True,
            text=True,
            timeout=TIER2_CREATE_TIMEOUT_S,
            check=False,
        )
        if svc_proc.returncode != 0:
            setup_error = (
                f'tier2 compose config --services failed: {_tail(svc_proc.stdout + svc_proc.stderr)}'
            )
            all_services: list[str] = []
        else:
            all_services = [line.strip() for line in svc_proc.stdout.splitlines() if line.strip()]

        if setup_error is None:
            dist_dir = repo_root / 'faults' / 'tier1' / 'dist'
            build_services: list[str] = []
            if dist_dir.is_dir() and any(dist_dir.glob('perennial_engine-*.whl')):
                build_services.append('worker')
            if 'pg-standby' in all_services:
                build_services.append('pg-standby')
            if 'worker' in build_services:
                base_build = _build_tier1_base_image(repo_root, compose_env)
                if base_build.returncode != 0:
                    setup_error = (
                        'tier1 base image build failed: '
                        f'{_tail(base_build.stdout + base_build.stderr)}'
                    )
            if setup_error is None and build_services:
                build = subprocess.run(
                    [*base_cmd, 'build', *build_services],
                    cwd=str(repo_root),
                    env=compose_env,
                    capture_output=True,
                    text=True,
                    timeout=TIER2_BUILD_TIMEOUT_S,
                    check=False,
                )
                if build.returncode != 0:
                    setup_error = f'tier2 compose build failed: {_tail(build.stdout + build.stderr)}'

        if setup_error is None:
            up = subprocess.run(
                [*base_cmd, 'up', '-d', 'pg-primary', 'toxiproxy', 'pg-standby'],
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=TIER2_UP_TIMEOUT_S,
                check=False,
            )
            if up.returncode != 0:
                setup_error = f'tier2 compose up failed: {_tail(up.stdout + up.stderr)}'

        if setup_error is None:
            core_or_runner = {'pg-primary', 'toxiproxy', 'pg-standby', 'runner'}
            create_services = [
                svc
                for svc in all_services
                if svc not in core_or_runner and (svc != 'pg-faketime' or needs_faketime)
            ]
            if create_services:
                create = subprocess.run(
                    [*base_cmd, 'create', *create_services],
                    cwd=str(repo_root),
                    env=compose_env,
                    capture_output=True,
                    text=True,
                    timeout=TIER2_CREATE_TIMEOUT_S,
                    check=False,
                )
                if create.returncode != 0:
                    setup_error = (
                        f'tier2 compose create failed: {_tail(create.stdout + create.stderr)}'
                    )

        if setup_error is None:
            run_cmd = [
                *base_cmd,
                'run',
                '--rm',
                '-e',
                f'FAULT_REPORT_DIR=/fault-out/{run_id}',
                '-e',
                f'FAULT_PROFILE={profile}',
                'runner',
                'python',
                '-m',
                'pytest',
                '-c',
                '/workspace/faults/tier2/pytest.ini',
                '-v',
                '--tb=short',
                *test_nodes,
            ]
            run_proc = subprocess.run(
                run_cmd,
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=HARNESS_EXEC_TIMEOUT_S,
                check=False,
            )
            report_json = host_out_dir / 'report.json'
            if report_json.is_file():
                data = json.loads(report_json.read_text(encoding='utf-8'))
                if run_proc.returncode != 0:
                    runner_error = (
                        f'tier2 harness runner exited {run_proc.returncode}: '
                        f'{_tail(run_proc.stdout + run_proc.stderr)}'
                    )
                if isinstance(data, dict):
                    outcomes.update(
                        rows_after_exit(
                            parse_harness_report_rows(data),
                            parse_failed_row_tests(data),
                            exit_code=run_proc.returncode,
                            exit_note=runner_error or '',
                        ),
                    )
            elif run_proc.returncode != 0:
                setup_error = (
                    f'tier2 harness runner exited {run_proc.returncode} with no report.json: '
                    f'stdout={_tail(run_proc.stdout, 240)} stderr={_tail(run_proc.stderr, 240)}'
                )
    except (OSError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
        setup_error = f'tier2 harness execution error: {exc}'
    finally:
        try:
            down = subprocess.run(
                [*base_cmd, 'down', '-v', '--remove-orphans'],
                cwd=str(repo_root),
                env=compose_env,
                capture_output=True,
                text=True,
                timeout=TIER2_DOWN_TIMEOUT_S,
                check=False,
            )
            if down.returncode != 0:
                teardown_error = (
                    f'tier2 compose down exited {down.returncode}: '
                    f'{_tail(down.stdout + down.stderr)}'
                )
        except (OSError, subprocess.TimeoutExpired) as exc:
            teardown_error = f'tier2 compose down error: {exc}'

    elapsed = round(time.monotonic() - started, 3)
    for row_id in unique_rows:
        if row_id not in outcomes:
            reason = setup_error or runner_error or 'row produced no record in tier2 harness report.json'
            outcomes[row_id] = (Verdict.SETUP_FAILED, elapsed, reason, None)
        elif teardown_error is not None:
            verdict, dur, summary, doc_ref = outcomes[row_id]
            outcomes[row_id] = (verdict, dur, f'{summary} | {teardown_error}', doc_ref)
    return outcomes


def _entry_subprocess_env(
    repo_root: Path,
    base_env: Mapping[str, str],
    safety: SafetyConfig,
    *,
    enable_pgbouncer_gate: bool,
) -> dict[str, str]:
    child_env = sanitized_subprocess_env(
        base_env,
        safety,
        enable_pgbouncer_gate=enable_pgbouncer_gate,
    )
    existing_pp = child_env.get('PYTHONPATH', '')
    child_env['PYTHONPATH'] = f'{repo_root}:{existing_pp}' if existing_pp else str(repo_root)
    return child_env


def execute_entries(
    repo_root: Path,
    entries: Sequence[ManifestEntry],
    *,
    env: Mapping[str, str],
    safety: SafetyConfig,
    profile: str,
    run_id: str,
    ts_runtime: str = 'node',
) -> list[EntryResult]:
    """Execute runnable entries and report ``NOT_EXERCISED`` for entries with unmet requirements."""
    caps = detect_host_capabilities(repo_root, env=env, safety=safety, profile=profile)
    default_env = _entry_subprocess_env(
        repo_root,
        env,
        safety,
        enable_pgbouncer_gate=False,
    )
    pgbouncer_env = _entry_subprocess_env(
        repo_root,
        env,
        safety,
        enable_pgbouncer_gate=True,
    )

    runnable_harness: list[ManifestEntry] = []
    pre_missing: dict[int, tuple[str, ...]] = {}
    for idx, entry in enumerate(entries):
        missing = missing_requirements_for(entry, caps)
        if missing:
            pre_missing[idx] = missing
        elif entry.runner is RunnerKind.HARNESS_ROW:
            runnable_harness.append(entry)

    harness_outcomes: dict[str, tuple[Verdict, float, str, str | None]] = {}
    if runnable_harness:
        tier1_harness, tier2_harness = _split_harness_entries_by_tier(runnable_harness)
        if tier1_harness:
            harness_outcomes.update(
                _run_harness_rows_batch(
                    repo_root,
                    tier1_harness,
                    env=default_env,
                    profile=profile,
                    run_id=run_id,
                ),
            )
        if tier2_harness:
            harness_outcomes.update(
                _run_tier2_harness_rows_batch(
                    repo_root,
                    tier2_harness,
                    env=default_env,
                    profile=profile,
                    run_id=run_id,
                ),
            )

    results: list[EntryResult] = []

    for idx, entry in enumerate(entries):
        missing = pre_missing.get(idx)
        if missing:
            detail = (
                entry.note or 'unbuilt proof or suite gap'
                if entry.runner is RunnerKind.MISSING
                else f'host missing requirements: {", ".join(missing)}'
            )
            results.append(
                EntryResult(
                    cell=entry.cell,
                    guarantee=entry.guarantee,
                    client=entry.client,
                    runner=entry.runner,
                    id=entry.id,
                    kind=entry.kind,
                    verdict=Verdict.NOT_EXERCISED,
                    duration_s=0.0,
                    detail=detail,
                    missing_requirements=missing,
                ),
            )
            continue

        entry_env = pgbouncer_env if Requirement.PGBOUNCER in entry.requires else default_env
        match entry.runner:
            case RunnerKind.HARNESS_ROW:
                verdict, dur, summary, doc_ref = harness_outcomes[entry.id]
                results.append(
                    EntryResult(
                        cell=entry.cell,
                        guarantee=entry.guarantee,
                        client=entry.client,
                        runner=entry.runner,
                        id=entry.id,
                        kind=entry.kind,
                        verdict=verdict,
                        duration_s=dur,
                        detail=summary,
                        doc_limit_ref=doc_ref,
                    ),
                )
            case RunnerKind.PYTEST:
                results.append(_run_pytest_entry(repo_root, entry, env=entry_env))
            case RunnerKind.CARGO:
                results.append(_run_cargo_entry(repo_root, entry, env=entry_env))
            case RunnerKind.TS_E2E:
                results.append(
                    _run_ts_entry(
                        repo_root, entry, runtime=ts_runtime, timeout_s=TS_E2E_EXEC_TIMEOUT_S, env=entry_env
                    ),
                )
            case RunnerKind.TS_UNIT:
                results.append(
                    _run_ts_entry(
                        repo_root, entry, runtime=ts_runtime, timeout_s=TS_UNIT_EXEC_TIMEOUT_S, env=entry_env
                    ),
                )
            case RunnerKind.MISSING:
                results.append(
                    EntryResult(
                        cell=entry.cell,
                        guarantee=entry.guarantee,
                        client=entry.client,
                        runner=entry.runner,
                        id=entry.id,
                        kind=entry.kind,
                        verdict=Verdict.NOT_EXERCISED,
                        duration_s=0.0,
                        detail=entry.note or 'unbuilt proof or suite gap',
                        missing_requirements=('unbuilt',),
                    ),
                )
            case _ as unreachable:
                assert_never(unreachable)

    return results
