"""``faults/evidence_page``: collect the results of a commit, and write the guarantees page from them.

Exit codes: 0 done, or ``--check`` found the page equal; 1 refused, or ``--check`` found a difference; 2 a wrong call.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Final, assert_never

from faults.evidence.claims import load_claims
from faults.evidence.judge import problem_text, problems
from faults.evidence.page import write_page
from faults.evidence.commit_source import SourceDiffers
from faults.evidence.traceability import (
    doc_guarantee_links,
    load_promises,
    load_unproven,
    trace_problem_text,
    trace_problems,
)
from faults.evidence.results import (
    CollectError,
    CommitsDiffer,
    CommitUnknown,
    NoReport,
    NotOfItsCommit,
    ReportUnreadable,
    collect,
    load_results,
    results_text,
)
from faults.runner.manifest import load_manifest
from faults.runner.model import Err

EXIT_OK: Final = 0
EXIT_REFUSED: Final = 1

SHOWN_FILES: Final = 10
"""Engine tuning: how many files of each kind a refusal names. It always gives the full count."""

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
CLAIMS: Final = REPO_ROOT / 'spec' / 'model' / 'guarantees.toml'
PROMISES: Final = REPO_ROOT / 'spec' / 'model' / 'promises.toml'
UNPROVEN: Final = REPO_ROOT / 'spec' / 'model' / 'unproven-promises.toml'
MANIFEST: Final = REPO_ROOT / 'faults' / 'manifest.toml'
RESULTS: Final = REPO_ROOT / 'faults' / 'evidence' / 'results.json'
PAGE: Final = REPO_ROOT / 'website' / 'src' / 'content' / 'docs' / 'concepts' / 'guarantees.md'
DOCS: Final = REPO_ROOT / 'website' / 'src' / 'content' / 'docs'


def _refuse(text: str) -> int:
    print(f'refused: {text}', file=sys.stderr)
    return EXIT_REFUSED


def _collect_error_text(error: CollectError) -> str:
    match error:
        case NotOfItsCommit(path=path, commit=commit, cause=SourceDiffers() as differs):
            kinds = (('changed', differs.changed), ('missing', differs.missing), ('added', differs.added))
            files = '\n'.join(f'{len(names)} {kind}: {", ".join(names[:SHOWN_FILES])}' for kind, names in kinds if names)
            return f'{path} did not run the tree of {commit}\n{files}'
        case NotOfItsCommit() | ReportUnreadable() | CommitUnknown() | CommitsDiffer() | NoReport():
            return str(error)
        case _ as unreachable:
            assert_never(unreachable)


def _collect(reports: Sequence[Path], results_path: Path) -> int:
    collected = collect(reports, REPO_ROOT)
    if isinstance(collected, Err):
        return _refuse(_collect_error_text(collected.error))
    results_path.write_text(results_text(collected.value), encoding='utf-8')
    print(f'{len(collected.value.verdicts)} proofs of the commit {collected.value.commit}: {results_path}')
    return EXIT_OK


def _write(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest)
    if isinstance(manifest, Err):
        return _refuse(manifest.error.message)
    claims = load_claims(args.claims, manifest.value)
    if isinstance(claims, Err):
        return _refuse(str(claims.error))
    results = load_results(args.results)
    if isinstance(results, Err):
        return _refuse(str(results.error))
    if found := problems(claims.value, manifest.value, results.value):
        return _refuse(f'{len(found)} claimed proofs did not pass\n' + '\n'.join(problem_text(problem) for problem in found))
    promises = load_promises(args.promises)
    if isinstance(promises, Err):
        return _refuse(str(promises.error))
    unproven = load_unproven(args.unproven)
    if isinstance(unproven, Err):
        return _refuse(str(unproven.error))
    links = doc_guarantee_links(args.docs)
    if isinstance(links, Err):
        return _refuse(str(links.error))
    if traced := trace_problems(promises.value, claims.value, unproven.value, links.value, manifest.value):
        return _refuse(f'{len(traced)} promise traceability problems\n' + '\n'.join(trace_problem_text(problem) for problem in traced))
    before = args.page.read_text(encoding='utf-8')
    written = write_page(before, claims.value, manifest.value, results.value)
    if isinstance(written, Err):
        return _refuse(str(written.error))
    if args.check:
        return EXIT_OK if written.value == before else _refuse(f'{args.page} is not what the results give')
    args.out.write_text(written.value, encoding='utf-8') if args.out else args.page.write_text(written.value, encoding='utf-8')
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog='faults/evidence_page', description=__doc__)
    steps = parser.add_subparsers(dest='step', required=True)
    collecting = steps.add_parser('collect', help='Join the report.json files of one commit into the results file.')
    collecting.add_argument('reports', nargs='+', type=Path)
    collecting.add_argument('--results', type=Path, default=RESULTS)
    writing = steps.add_parser('write', help='Write the marked blocks of the page from the claims and the results.')
    writing.add_argument('--claims', type=Path, default=CLAIMS)
    writing.add_argument('--promises', type=Path, default=PROMISES)
    writing.add_argument('--unproven', type=Path, default=UNPROVEN)
    writing.add_argument('--manifest', type=Path, default=MANIFEST)
    writing.add_argument('--results', type=Path, default=RESULTS)
    writing.add_argument('--page', type=Path, default=PAGE)
    writing.add_argument('--docs', type=Path, default=DOCS)
    target = writing.add_mutually_exclusive_group()
    target.add_argument('--check', action='store_true', help='Compare the page with the results. Write nothing.')
    target.add_argument('--out', type=Path, default=None, help='Write to this file and leave the page as it is.')
    args = parser.parse_args(argv)
    return _collect(args.reports, args.results) if args.step == 'collect' else _write(args)
