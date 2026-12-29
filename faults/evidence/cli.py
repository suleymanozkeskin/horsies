"""``faults/evidence_page``: collect the results of a commit, and write the guarantees page from them.

Exit codes: 0 done, or ``--check`` found the page equal; 1 refused, or ``--check`` found a difference; 2 a wrong call.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Final

from faults.evidence.claims import load_claims
from faults.evidence.judge import problem_text, problems
from faults.evidence.page import write_page
from faults.evidence.results import collect, load_results, results_text
from faults.runner.manifest import load_manifest
from faults.runner.model import Err

EXIT_OK: Final = 0
EXIT_REFUSED: Final = 1

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
CLAIMS: Final = REPO_ROOT / 'spec' / 'model' / 'guarantees.toml'
MANIFEST: Final = REPO_ROOT / 'faults' / 'manifest.toml'
RESULTS: Final = REPO_ROOT / 'faults' / 'evidence' / 'results.json'
PAGE: Final = REPO_ROOT / 'website' / 'src' / 'content' / 'docs' / 'concepts' / 'guarantees.md'


def _refuse(text: str) -> int:
    print(f'refused: {text}', file=sys.stderr)
    return EXIT_REFUSED


def _collect(reports: Sequence[Path], results_path: Path) -> int:
    collected = collect(reports)
    if isinstance(collected, Err):
        return _refuse(str(collected.error))
    results_path.write_text(results_text(collected.value), encoding='utf-8')
    print(f'{len(collected.value.verdicts)} proofs of the commit {collected.value.commit}: {results_path}')
    return EXIT_OK


def _write(args: argparse.Namespace) -> int:
    claims = load_claims(args.claims)
    if isinstance(claims, Err):
        return _refuse(str(claims.error))
    manifest = load_manifest(args.manifest)
    if isinstance(manifest, Err):
        return _refuse(manifest.error.message)
    results = load_results(args.results)
    if isinstance(results, Err):
        return _refuse(str(results.error))
    if found := problems(claims.value, manifest.value, results.value):
        return _refuse(f'{len(found)} claimed proofs did not pass\n' + '\n'.join(problem_text(problem) for problem in found))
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
    writing.add_argument('--manifest', type=Path, default=MANIFEST)
    writing.add_argument('--results', type=Path, default=RESULTS)
    writing.add_argument('--page', type=Path, default=PAGE)
    target = writing.add_mutually_exclusive_group()
    target.add_argument('--check', action='store_true', help='Compare the page with the results. Write nothing.')
    target.add_argument('--out', type=Path, default=None, help='Write to this file and leave the page as it is.')
    args = parser.parse_args(argv)
    return _collect(args.reports, args.results) if args.step == 'collect' else _write(args)
