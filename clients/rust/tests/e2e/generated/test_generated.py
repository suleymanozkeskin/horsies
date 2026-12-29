"""Runs generated cases through the Rust driver and judges them with the Python checker.

Run as a set shard:  python test_generated.py --set landing --shard 0/4
Run as a seed block: python test_generated.py --first 1 --last 250 --out results.json --jobs 4
Run as a test:        pytest test_generated.py -q

The set comes from `clients/python/tests/e2e/generated/sets.toml` through the Python layer; a set runs its seeds, the
repeated seeds and every corpus entry (the Python corpus and the Rust corpus in `clients/rust/tests/e2e/generated/corpus`).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime
import itertools
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
WORKTREE = HERE.parents[4]
# The Python generated layer lives at clients/python/tests/e2e/generated in the repository tree. The test imports it
# as `tests.e2e.generated`, so the import root is clients/python. PERENNIAL_GEN_PYTHON_ROOT names another checkout of the
# repository to read that layer from (read-only).
PYTHON_ROOT = pathlib.Path(os.environ.get('PERENNIAL_GEN_PYTHON_ROOT', str(WORKTREE)))
PYTHON_IMPORT_ROOT = PYTHON_ROOT / 'clients' / 'python'
PYTHON_GENERATED = PYTHON_IMPORT_ROOT / 'tests' / 'e2e' / 'generated'
if str(PYTHON_IMPORT_ROOT) not in sys.path:
    sys.path.insert(0, str(PYTHON_IMPORT_ROOT))

from tests.e2e.generated.bulk import repeat_difference  # noqa: E402
from tests.e2e.generated.case import Case, canonical_json  # noqa: E402
from tests.e2e.generated.checks import CheckReport, format_report, judge  # noqa: E402
from tests.e2e.generated.corpus import CorpusEntry, known_open_signatures, load_corpus  # noqa: E402
from tests.e2e.generated.failure import report_failure_sync, target_of  # noqa: E402
from tests.e2e.generated.generate import generate  # noqa: E402
from tests.e2e.generated.selection import CorpusItem, FileItem, Item, RepeatItem, SeedItem, item_id, select_items  # noqa: E402
from tests.e2e.generated.sets import SET_NAMES, load_sets, parse_shard  # noqa: E402
from tests.e2e.generated.signature import Signature, signatures_of  # noqa: E402

DRIVER = pathlib.Path(os.environ.get('PERENNIAL_GEN_DRIVER', str(WORKTREE / 'target' / 'debug' / 'generated-driver')))
RUST_CORPUS = HERE / 'corpus'
PYTHON_CORPUS = PYTHON_GENERATED / 'corpus'
SAFE_NAME = re.compile(r'[^A-Za-z0-9_.-]')


@dataclasses.dataclass(frozen=True, slots=True)
class Observed:
    """One driven, observed and checked case."""

    case: Case
    report: CheckReport
    signatures: tuple[Signature, ...]
    seconds: float
    case_text: str
    observation_path: pathlib.Path


@dataclasses.dataclass(frozen=True, slots=True)
class Unobserved:
    """One case that gave no observation: a harness error or a grid/engine refusal."""

    outcome: str
    message: str
    seconds: float


RunOutcome = Observed | Unobserved


def load_entries() -> tuple[CorpusEntry, ...]:
    entries = list(load_corpus(PYTHON_CORPUS))
    if RUST_CORPUS.is_dir():
        entries.extend(load_corpus(RUST_CORPUS))
    names = [entry.name for entry in entries]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise SystemExit(f'the corpus folders repeat entry names: {", ".join(repeated)}')
    return tuple(entries)


def safe_name(text: str) -> str:
    return SAFE_NAME.sub('_', text)


def run_case(case: Case, out_dir: pathlib.Path, tag: str) -> RunOutcome:
    out_dir.mkdir(parents=True, exist_ok=True)
    case_text = canonical_json(case)
    case_path = out_dir / f'case_{tag}.json'
    obs_path = out_dir / f'observation_{tag}.json'
    case_path.write_text(case_text, encoding='utf-8')
    started = time.monotonic()
    try:
        done = subprocess.run(
            [str(DRIVER), '--case', str(case_path), '--out', str(obs_path)],
            capture_output=True,
            text=True,
            timeout=240,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return Unobserved('harness_error', 'driver timeout', time.monotonic() - started)
    seconds = time.monotonic() - started
    if done.returncode != 0:
        return Unobserved('harness_error', f'driver exit {done.returncode}: {done.stderr[-2000:]}', seconds)
    try:
        data = json.loads(obs_path.read_text(encoding='utf-8'))
    except Exception as failure:  # noqa: BLE001
        return Unobserved('harness_error', f'observation read: {failure}', seconds)
    if 'not_observed' in data:
        return Unobserved('not_observed', json.dumps(data['not_observed'], sort_keys=True), seconds)
    report: CheckReport = judge(case, data)
    return Observed(case, report, signatures_of(report), seconds, case_text, obs_path)


def failing_message(prefix: str, outcome: Observed, item: Item, corpus: tuple[CorpusEntry, ...], work: pathlib.Path) -> dict[str, Any]:
    result: dict[str, Any] = {
        'outcome': 'unknown',
        'names': [],
        'broken': list(outcome.report.broken),
        'signatures': [signature.text() for signature in outcome.signatures],
        'seconds': outcome.seconds,
        'case': outcome.case_text,
    }
    target = target_of(outcome.signatures, corpus)
    if target is None:
        result['message'] = f'{prefix}\n{format_report(outcome.report)}' if prefix else format_report(outcome.report)
        return result
    counter = itertools.count()
    shrink_dir = work / f'shrink_{safe_name(item_id(item))}'

    def reproduce(candidate: Case) -> tuple[Signature, ...]:
        ran = run_case(candidate, shrink_dir, f'candidate_{next(counter)}')
        return ran.signatures if isinstance(ran, Observed) else ()

    try:
        draft = report_failure_sync(outcome.case, outcome.report, target, reproduce)
        result['message'] = f'{prefix}\n{draft.text}' if prefix else draft.text
        result['corpus_entry_name'] = draft.entry.name
    except Exception as failure:  # noqa: BLE001
        result['message'] = f'{prefix}\n{format_report(outcome.report)}\nshrink failed: {failure}'
    return result


def outcome_for_item(item: Item, out_dir: pathlib.Path, corpus: tuple[CorpusEntry, ...], work: pathlib.Path) -> dict[str, Any]:
    tag = safe_name(item_id(item))
    entry: CorpusEntry | None = None
    match item:
        case SeedItem(seed=seed):
            case = generate(seed)
            runs: tuple[Case, ...] = (case,)
        case FileItem(case=case):
            runs = (case,)
        case CorpusItem(entry=found):
            entry = found
            case = entry.case
            runs = (case,)
        case RepeatItem(seed=seed):
            case = generate(seed)
            runs = (case, case)
    outcomes = [run_case(run, out_dir, f'{tag}_{position}') for position, run in enumerate(runs, start=1)]
    for ran in outcomes:
        if isinstance(ran, Unobserved):
            return {
                'id': item_id(item),
                'seed': case.seed,
                'mode': case.mode,
                'outcome': ran.outcome,
                'message': ran.message,
                'seconds': ran.seconds,
            }
    observed = [ran for ran in outcomes if isinstance(ran, Observed)]
    first = observed[0]
    result: dict[str, Any] = {
        'id': item_id(item),
        'seed': case.seed,
        'mode': case.mode,
        'seconds': first.seconds,
        'case': first.case_text,
    }
    if len(observed) == 2:
        difference = repeat_difference(observed[0].report, observed[1].report)
        if difference is not None:
            result.update(
                {
                    'outcome': 'unknown',
                    'names': [],
                    'broken': list(observed[0].report.broken),
                    'signatures': [signature.text() for signature in observed[0].signatures],
                    'message': f'seed {int(case.seed, 16)}: two runs disagree: {difference}',
                }
            )
            return result
    report = first.report
    signatures = first.signatures
    known = known_open_signatures(corpus)
    if entry is not None:
        if report.passed:
            if entry.status == 'fixed':
                result.update({'outcome': 'passed', 'names': [], 'broken': [], 'signatures': [], 'message': ''})
            else:
                result.update(
                    {
                        'outcome': 'unknown',
                        'names': [],
                        'broken': [],
                        'signatures': [],
                        'message': f'corpus {entry.name}: the target {entry.target.text()} is gone',
                    }
                )
            return result
        if entry.status == 'fixed':
            result.update(failing_message(f'corpus {entry.name} is fixed but fails:', first, item, corpus, work))
            return result
        if entry.target not in signatures:
            result.update(
                {
                    'outcome': 'unknown',
                    'names': [],
                    'broken': list(report.broken),
                    'signatures': [signature.text() for signature in signatures],
                    'message': f'corpus {entry.name}: the target {entry.target.text()} is gone',
                }
            )
            return result
        new = tuple(signature for signature in signatures if signature not in known)
        if new:
            result.update(failing_message(f'corpus {entry.name}: a new finding:', first, item, corpus, work))
            return result
        names = tuple(found.name for found in corpus if found.status == 'open' and any(s in found.known for s in signatures))
        result.update(
            {
                'outcome': 'known',
                'names': list(names),
                'broken': list(report.broken),
                'signatures': [signature.text() for signature in signatures],
                'message': f'known ({", ".join(names)}): {", ".join(report.broken)}',
            }
        )
        return result
    if report.passed:
        result.update({'outcome': 'passed', 'names': [], 'broken': [], 'signatures': [], 'message': ''})
        return result
    new = tuple(signature for signature in signatures if signature not in known)
    if not new:
        names = tuple(found.name for found in corpus if found.status == 'open' and any(s in found.known for s in signatures))
        result.update(
            {
                'outcome': 'known',
                'names': list(names),
                'broken': list(report.broken),
                'signatures': [signature.text() for signature in signatures],
                'message': f'known ({", ".join(names)}): {", ".join(report.broken)}',
            }
        )
        return result
    result.update(failing_message('', first, item, corpus, work))
    return result


def run_items(items: tuple[Item, ...], corpus: tuple[CorpusEntry, ...], jobs: int, quiet: bool) -> list[dict[str, Any]]:
    if not DRIVER.is_file():
        raise SystemExit(f'the Rust driver binary is not there: {DRIVER}')
    if not os.environ.get('PERENNIAL_TEST_DATABASE_URL'):
        raise SystemExit('PERENNIAL_TEST_DATABASE_URL is not set')
    os.environ.setdefault('PERENNIAL_TEST_DATABASE_PREFIX', 'perennial_genrs_')
    base = pathlib.Path(os.environ['PERENNIAL_GEN_OUT']) if os.environ.get('PERENNIAL_GEN_OUT') else None
    cleanup: tempfile.TemporaryDirectory[str] | None = None
    if base is not None:
        base.mkdir(parents=True, exist_ok=True)
        work = base
    else:
        cleanup = tempfile.TemporaryDirectory(prefix='perennial-genrs-')
        work = pathlib.Path(cleanup.name)
    results: list[dict[str, Any]] = [{} for _ in items]
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            futures = {
                pool.submit(outcome_for_item, item, work / safe_name(item_id(item)), corpus, work): (index, item)
                for index, item in enumerate(items)
            }
            done = 0
            for future in concurrent.futures.as_completed(futures):
                index, item = futures[future]
                try:
                    result = future.result()
                except Exception as failure:  # noqa: BLE001
                    result = {
                        'id': item_id(item),
                        'outcome': 'harness_error',
                        'message': f'{type(failure).__name__}: {failure}',
                    }
                results[index] = result
                done += 1
                if result.get('outcome') not in ('passed', 'known'):
                    print(f"item {result.get('id', '?')} {result['outcome']}:", flush=True)
                    print(result.get('message', ''), flush=True)
                if not quiet and done % 25 == 0:
                    counts: dict[str, int] = {}
                    for found in results:
                        if found:
                            counts[found['outcome']] = counts.get(found['outcome'], 0) + 1
                    print(f'items {done}/{len(items)} done {counts}', flush=True)
    finally:
        if cleanup is not None:
            cleanup.cleanup()
    return results


def summarize(results: list[dict[str, Any]]) -> dict[str, Any]:
    counts: dict[str, int] = {}
    known_by_name: dict[str, int] = {}
    for item in results:
        counts[item['outcome']] = counts.get(item['outcome'], 0) + 1
        if item['outcome'] == 'known':
            for name in item.get('names', []):
                known_by_name[name] = known_by_name.get(name, 0) + 1
    return {'counts': counts, 'known_by_name': known_by_name}


def items_for(args: argparse.Namespace, corpus: tuple[CorpusEntry, ...]) -> tuple[Item, ...]:
    shard = parse_shard(args.shard)
    if args.date is not None:
        day = datetime.date.fromisoformat(args.date)
    else:
        day = datetime.datetime.now(datetime.timezone.utc).date()
    if args.set_name is not None:
        spec = load_sets()[args.set_name]
        return select_items((), (), spec, corpus, day, shard)
    if args.seeds is not None:
        seeds = tuple(int(part) for part in args.seeds.split(',') if part)
    else:
        seeds = tuple(range(args.first, args.last + 1))
    return select_items(seeds, (), None, corpus, day, shard)


def test_the_landing_set_passes() -> None:
    corpus = load_entries()
    args = argparse.Namespace(set_name='landing', shard='0/1', date=None, seeds=None, first=1, last=1000)
    results = run_items(items_for(args, corpus), corpus, int(os.environ.get('PERENNIAL_GEN_JOBS', '4')), True)
    bad = [item for item in results if item['outcome'] not in ('passed', 'known')]
    if bad:
        for item in bad[:10]:
            print(item.get('message', ''))
        raise AssertionError(f'{len(bad)} landing set cases failed')


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description='Run generated cases through the Rust driver and judge them.')
    parser.add_argument('--set', dest='set_name', choices=SET_NAMES, default=None)
    parser.add_argument('--shard', default='0/1')
    parser.add_argument('--date', default=None)
    parser.add_argument('--first', type=int, default=1)
    parser.add_argument('--last', type=int, default=1000)
    parser.add_argument('--seeds', default=None)
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--out', default=None)
    parser.add_argument('--quiet', action='store_true')
    args = parser.parse_args(argv)
    corpus = load_entries()
    items = items_for(args, corpus)
    results = run_items(items, corpus, args.jobs, args.quiet)
    summary = summarize(results)
    print(json.dumps(summary, indent=2, sort_keys=True))
    if args.out:
        out_path = pathlib.Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(
                {'set': args.set_name, 'shard': args.shard, 'date': args.date, 'summary': summary, 'results': results},
                indent=1,
                sort_keys=True,
            ),
            encoding='utf-8',
        )
    bad = [item for item in results if item['outcome'] not in ('passed', 'known')]
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
