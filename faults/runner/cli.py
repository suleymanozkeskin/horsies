"""CLI entry point for ``faults/run``.

Exit-code policy:
- ``0``: default mode when every selected entry is ``GREEN``, ``AMBER``,
  ``INCONCLUSIVE``, or ``NOT_EXERCISED``; ``--baseline`` when no entry is
  ``SETUP_FAILED``; ``--resolve-only`` when every runnable entry resolves.
- ``1``: default mode when any entry is ``RED`` or ``SETUP_FAILED``;
  ``--assert-all-green`` when any entry is not ``GREEN`` (including ``AMBER``,
  ``INCONCLUSIVE``, or ``NOT_EXERCISED``); ``--baseline`` when any entry is
  ``SETUP_FAILED``; ``--resolve-only`` when any entry fails resolution.
- ``2``: CLI usage error, manifest schema error, unknown guarantee, missing
  opt-in, missing database/pooler URL, invalid ``PERENNIAL_TEST_DATABASE_PREFIX``,
  or server disposability refusal.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Final, assert_never

from faults.runner.execute import execute_entries
from faults.runner.manifest import load_manifest, select_entries
from faults.runner.model import (
    ClientKind,
    EntrySelector,
    Err,
    Outcome,
    SelectAll,
    SelectClient,
    SelectGuarantee,
    Verdict,
)
from faults.runner.report import (
    RunReportMetadata,
    build_rollups,
    run_environment_facts,
    utc_now_iso,
    write_run_report,
)
from faults.runner.resolve import resolve_entries
from faults.runner.source import read_source
from faults.runner.safety import (
    OPT_IN_FLAG,
    DisposabilityError,
    probe_server_disposability,
    validate_execution_safety,
)

EXIT_OK: Final = 0
EXIT_FAILED: Final = 1
EXIT_USAGE_OR_REFUSED: Final = 2

type DisposabilityProbe = Callable[
    [str, str, Path],
    Outcome[None, DisposabilityError],
]


def repo_root_from_here() -> Path:
    """Locate the repository root from ``faults/runner/cli.py``."""
    return Path(__file__).resolve().parents[2]


def _git_sha(repo_root: Path) -> str:
    try:
        proc = subprocess.run(
            ['git', 'rev-parse', '--short=12', 'HEAD'],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        pass
    return 'unknown'


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='faults/run',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            'Run or resolve Perennial durability proof manifest entries across '
            'core, Python, Rust, TypeScript, and Tier 1 fault rows.'
        ),
        epilog=(
            'Exit codes:\n'
            '  0  Default: all entries are GREEN, AMBER, INCONCLUSIVE, or NOT_EXERCISED\n'
            '     (--assert-all-green requires every entry to be GREEN; --baseline fails\n'
            '     only on SETUP_FAILED; --resolve-only exits 0 when all entries resolve).\n'
            '  1  Product/setup failure (RED or SETUP_FAILED in default mode, any non-GREEN\n'
            '     under --assert-all-green, or unresolved entries under --resolve-only).\n'
            '  2  Refusal before execution (usage error, invalid manifest, missing opt-in\n'
            '     or required URL, invalid database prefix, or non-disposable server).'
        ),
    )
    parser.add_argument(
        '--guarantee',
        action='append',
        default=[],
        metavar='ID',
        help='Guarantee id to select (repeatable or comma-separated; combinable with --client).',
    )
    parser.add_argument(
        '--client',
        choices=(
            ClientKind.CORE.value,
            ClientKind.PYTHON.value,
            ClientKind.RUST.value,
            ClientKind.TYPESCRIPT.value,
        ),
        help='Select proofs for core alone or one client family plus its shared core dependencies.',
    )
    parser.add_argument(
        '--all',
        action='store_true',
        help='Select every manifest entry; entries whose host requirements are unmet report NOT_EXERCISED.',
    )

    parser.add_argument(
        '--resolve-only',
        action='store_true',
        help=(
            'Resolve every runnable entry via pytest --collect-only, cargo test -- --list, '
            'TypeScript test titles, and harness fault_row markers without executing anything '
            'or connecting to any database.'
        ),
    )
    parser.add_argument(
        OPT_IN_FLAG,
        dest='opt_in_drops_databases',
        action='store_true',
        help='Required safety opt-in to execute proofs (alternative: PERENNIAL_FAULTS_OPT_IN=1).',
    )
    parser.add_argument(
        '--profile',
        choices=('fast', 'default-bounds'),
        default='fast',
        help='Fault harness timing profile (default: fast).',
    )
    parser.add_argument(
        '--ts-runtime',
        choices=('node', 'bun'),
        default='node',
        help='TypeScript e2e runtime when running ts-e2e entries (default: node).',
    )
    parser.add_argument(
        '--manifest',
        type=Path,
        default=None,
        help='Path to manifest TOML (default: <repo>/faults/manifest.toml).',
    )
    parser.add_argument(
        '--out-dir',
        type=Path,
        default=None,
        help='Directory to write report.json and report.md (default: <repo>/faults/out/<run_id>).',
    )
    parser.add_argument(
        '--commit',
        default=None,
        metavar='SHA',
        help='The commit of the tree, for a tree without git (default: read from git). The report records the source, and faults/evidence_page compares it.',
    )
    parser.add_argument(
        '--assert-all-green',
        action='store_true',
        help='Exit non-zero if any selected entry finishes with a verdict other than GREEN.',
    )
    parser.add_argument(
        '--baseline',
        action='store_true',
        help='Record RED/AMBER/INCONCLUSIVE/NOT_EXERCISED without failing; fail only on SETUP_FAILED.',
    )
    return parser


def _parse_selector(args: argparse.Namespace) -> tuple[EntrySelector | None, str, str | None]:
    raw_guarantees: list[str] = []
    for item in args.guarantee:
        for part in item.split(','):
            cleaned = part.strip()
            if cleaned:
                raw_guarantees.append(cleaned)
    if args.all and (raw_guarantees or args.client is not None):
        return None, '', '--all cannot be combined with --guarantee or --client'
    if raw_guarantees:
        client = ClientKind(args.client) if args.client is not None else None
        label = f'--guarantee {",".join(raw_guarantees)}'
        if client is not None:
            label = f'{label} --client {client.value}'
        return SelectGuarantee(guarantees=tuple(raw_guarantees), client=client), label, None
    if args.client is not None:
        client = ClientKind(args.client)
        return SelectClient(client=client), f'--client {client.value}', None
    if args.all:
        return SelectAll(), '--all', None
    if args.resolve_only:
        return SelectAll(), '--resolve-only (all)', None
    return (
        None,
        '',
        'choose one of --guarantee <id>, --client <core|python|rust|typescript>, --all, or --resolve-only',
    )


def _default_disposability_probe(
    database_url: str,
    allowed_prefix: str,
    repo_root: Path,
) -> Outcome[None, DisposabilityError]:
    return probe_server_disposability(
        database_url,
        allowed_prefix=allowed_prefix,
        repo_root=repo_root,
    )


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    repo_root: Path | None = None,
    env: Mapping[str, str] | None = None,
    disposability_probe: DisposabilityProbe | None = None,
) -> int:
    """Execute ``faults/run`` with explicit ``argv``, ``repo_root``, and ``env``."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    root = repo_root if repo_root is not None else repo_root_from_here()
    runtime_env = os.environ if env is None else env

    selector, selector_label, selector_error = _parse_selector(args)
    if selector is None:
        print(f'error: {selector_error}', file=sys.stderr)
        return EXIT_USAGE_OR_REFUSED

    manifest_path = args.manifest if args.manifest is not None else (root / 'faults' / 'manifest.toml')
    manifest_res = load_manifest(manifest_path)
    if isinstance(manifest_res, Err):
        print(f'error: {manifest_res.error.message}', file=sys.stderr)
        return EXIT_USAGE_OR_REFUSED
    manifest = manifest_res.value

    selected_res = select_entries(manifest, selector)
    if isinstance(selected_res, Err):
        print(f'error: {selected_res.error.message}', file=sys.stderr)
        return EXIT_USAGE_OR_REFUSED
    selected = selected_res.value

    if args.resolve_only:
        report = resolve_entries(root, selected)
        print(
            f'resolve-only: checked={report.checked_count} '
            f'missing_placeholders={report.skipped_missing_count} '
            f'unresolved={len(report.unresolved)} '
            f'by_runner={report.by_runner_counts}',
        )
        if not report.ok:
            for item in report.unresolved:
                print(
                    f'UNRESOLVED [{item.runner}] cell={item.cell} client={item.client} '
                    f'id={item.id!r}: {item.reason}',
                    file=sys.stderr,
                )
            return EXIT_FAILED
        return EXIT_OK

    require_pooler = isinstance(selector, SelectGuarantee)
    safety_res = validate_execution_safety(
        selected,
        env=runtime_env,
        opt_in_flag=bool(args.opt_in_drops_databases),
        require_pooler_if_selected=require_pooler,
    )
    if isinstance(safety_res, Err):
        err = safety_res.error
        print(f'error ({type(err).__name__}): {err.message}', file=sys.stderr)
        return EXIT_USAGE_OR_REFUSED
    safety = safety_res.value

    if safety.needs_postgres and safety.test_database_url is not None:
        probe = disposability_probe or _default_disposability_probe
        probe_res = probe(safety.test_database_url, safety.database_prefix, root)
        if isinstance(probe_res, Err):
            err = probe_res.error
            print(f'error ({type(err).__name__}): {err.message}', file=sys.stderr)
            return EXIT_USAGE_OR_REFUSED

    source = read_source(root)
    run_id = uuid.uuid4().hex[:12]
    started_at = utc_now_iso()
    results = execute_entries(
        root,
        selected,
        env=runtime_env,
        safety=safety,
        profile=args.profile,
        run_id=run_id,
        ts_runtime=args.ts_runtime,
    )
    finished_at = utc_now_iso()
    if read_source(root) != source:
        print('error: the source changed during the run, so its results belong to no commit', file=sys.stderr)
        return EXIT_FAILED

    out_dir = args.out_dir if args.out_dir is not None else (root / 'faults' / 'out' / run_id)
    env_facts = run_environment_facts(runtime_env)
    metadata = RunReportMetadata(
        run_id=run_id,
        git_sha=args.commit if args.commit is not None else _git_sha(root),
        selector=selector_label,
        profile=args.profile,
        started_at=started_at,
        finished_at=finished_at,
        source=source,
        ci_run_url=env_facts['ci_run_url'],
        runner_image=env_facts['runner_image'],
        postgres_version=env_facts['postgres_version'],
        build_kind=env_facts['build_kind'],
    )
    json_path, md_path = write_run_report(out_dir, metadata=metadata, results=results)
    cell_rollups, guarantee_rollups = build_rollups(results)

    print(
        f'faults/run complete: run_id={run_id} guarantees={len(guarantee_rollups)} '
        f'cells={len(cell_rollups)} entries={len(results)}',
    )
    print(f'report json: {json_path}')
    print(f'report md:   {md_path}')

    if args.assert_all_green:
        if any(r.verdict is not Verdict.GREEN for r in results):
            return EXIT_FAILED
        return EXIT_OK

    if args.baseline:
        if any(r.verdict is Verdict.SETUP_FAILED for r in results):
            return EXIT_FAILED
        return EXIT_OK

    for res in results:
        match res.verdict:
            case Verdict.RED | Verdict.SETUP_FAILED:
                return EXIT_FAILED
            case Verdict.GREEN | Verdict.AMBER | Verdict.INCONCLUSIVE | Verdict.NOT_EXERCISED:
                pass
            case _ as unreachable:
                assert_never(unreachable)
    return EXIT_OK


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == '__main__':
    main()
