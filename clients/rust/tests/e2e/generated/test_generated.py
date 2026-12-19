"""Runs generated cases (seeds 1 to 1,000) through the Rust driver and judges them with the Python checker.

Run as a test:  pytest test_generated.py -q
Run as a shard: python test_generated.py --first 1 --last 250 --out results.json --jobs 4
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
from typing import Any

HERE = pathlib.Path(__file__).resolve().parent
WORKTREE = HERE.parents[4]
# The Python generated layer lives at clients/python/tests/e2e/generated in the repository tree. The test imports it
# as `tests.e2e.generated`, so the import root is clients/python. HORSIES_GEN_PYTHON_ROOT names another checkout of the
# repository to read that layer from (read-only) until the layer lands in this tree.
PYTHON_ROOT = pathlib.Path(os.environ.get('HORSIES_GEN_PYTHON_ROOT', str(WORKTREE)))
PYTHON_IMPORT_ROOT = PYTHON_ROOT / 'clients' / 'python'
PYTHON_GENERATED = PYTHON_IMPORT_ROOT / 'tests' / 'e2e' / 'generated'
if str(PYTHON_IMPORT_ROOT) not in sys.path:
    sys.path.insert(0, str(PYTHON_IMPORT_ROOT))

from tests.e2e.generated.case import canonical_json  # noqa: E402
from tests.e2e.generated.checks import CheckReport, format_report, judge  # noqa: E402
from tests.e2e.generated.corpus import CorpusEntry, known_open_signatures, load_corpus  # noqa: E402
from tests.e2e.generated.generate import generate  # noqa: E402
from tests.e2e.generated.signature import signatures_of  # noqa: E402

DRIVER = pathlib.Path(os.environ.get('HORSIES_GEN_DRIVER', str(WORKTREE / 'target' / 'debug' / 'generated-driver')))
RUST_CORPUS = HERE / 'corpus'


def load_entries() -> tuple[CorpusEntry, ...]:
    entries = list(load_corpus(PYTHON_GENERATED / 'corpus'))
    if RUST_CORPUS.is_dir():
        entries.extend(load_corpus(RUST_CORPUS))
    return tuple(entries)


def outcome_of(seed: int, out_dir: pathlib.Path, corpus: tuple[CorpusEntry, ...]) -> dict[str, Any]:
    case = generate(seed)
    case_text = canonical_json(case)
    case_path = out_dir / f'case_{seed}.json'
    obs_path = out_dir / f'observation_{seed}.json'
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
        return {'seed': seed, 'mode': case.mode, 'outcome': 'harness_error', 'message': 'driver timeout'}
    seconds = time.monotonic() - started
    if done.returncode != 0:
        return {
            'seed': seed,
            'mode': case.mode,
            'outcome': 'harness_error',
            'message': f'driver exit {done.returncode}: {done.stderr[-2000:]}',
            'seconds': seconds,
        }
    try:
        data = json.loads(obs_path.read_text(encoding='utf-8'))
    except Exception as failure:  # noqa: BLE001
        return {'seed': seed, 'mode': case.mode, 'outcome': 'harness_error', 'message': f'observation read: {failure}'}
    if 'not_observed' in data:
        return {
            'seed': seed,
            'mode': case.mode,
            'outcome': 'not_observed',
            'message': json.dumps(data['not_observed'], sort_keys=True),
            'seconds': seconds,
        }
    report: CheckReport = judge(case, data)
    if report.passed:
        return {'seed': seed, 'mode': case.mode, 'outcome': 'passed', 'seconds': seconds}
    signatures = signatures_of(report)
    known = known_open_signatures(corpus)
    new = tuple(signature for signature in signatures if signature not in known)
    names = tuple(
        entry.name
        for entry in corpus
        if entry.status == 'open' and any(signature in entry.known for signature in signatures)
    )
    result: dict[str, Any] = {
        'seed': seed,
        'mode': case.mode,
        'outcome': 'unknown' if new else 'known',
        'names': list(names),
        'broken': list(report.broken),
        'signatures': [signature.text() for signature in signatures],
        'seconds': seconds,
    }
    if new:
        result['message'] = format_report(report)
        result['case'] = case_text
        result['observation_path'] = str(obs_path)
    else:
        result['message'] = f'known ({", ".join(names)}): {", ".join(report.broken)}'
    return result


def run_seeds(first: int, last: int, jobs: int, out_path: pathlib.Path | None, progress: bool) -> list[dict[str, Any]]:
    if not DRIVER.is_file():
        raise SystemExit(f'the Rust driver binary is not there: {DRIVER}')
    if not os.environ.get('HORSIES_TEST_DATABASE_URL'):
        raise SystemExit('HORSIES_TEST_DATABASE_URL is not set')
    os.environ.setdefault('HORSIES_TEST_DATABASE_PREFIX', 'horsies_genrs_')
    corpus = load_entries()
    base = pathlib.Path(os.environ.get('HORSIES_GEN_OUT', '')) if os.environ.get('HORSIES_GEN_OUT') else None
    if base is not None:
        base.mkdir(parents=True, exist_ok=True)
        work = base
        cleanup = None
    else:
        cleanup = tempfile.TemporaryDirectory(prefix='horsies-genrs-')
        work = pathlib.Path(cleanup.name)
    results: list[dict[str, Any]] = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            futures = {pool.submit(outcome_of, seed, work, corpus): seed for seed in range(first, last + 1)}
            for future in concurrent.futures.as_completed(futures):
                seed = futures[future]
                try:
                    result = future.result()
                except Exception as failure:  # noqa: BLE001
                    result = {'seed': seed, 'mode': '?', 'outcome': 'harness_error', 'message': f'{type(failure).__name__}: {failure}'}
                results.append(result)
                if progress and len(results) % 25 == 0:
                    counts: dict[str, int] = {}
                    for item in results:
                        counts[item['outcome']] = counts.get(item['outcome'], 0) + 1
                    print(f'seeds {first}-{last}: {len(results)} done {counts}', flush=True)
    finally:
        if cleanup is not None:
            cleanup.cleanup()
    results.sort(key=lambda item: item['seed'])
    if out_path is not None:
        out_path.write_text(json.dumps({'first': first, 'last': last, 'results': results}, indent=1, sort_keys=True), encoding='utf-8')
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


def test_seeds_1_to_1000() -> None:
    results = run_seeds(1, 1000, int(os.environ.get('HORSIES_GEN_JOBS', '4')), None, True)
    summary = summarize(results)
    print(json.dumps(summary, indent=2, sort_keys=True))
    unknown = [item for item in results if item['outcome'] in ('unknown', 'harness_error', 'not_observed')]
    if unknown:
        for item in unknown[:10]:
            print(item.get('message', ''))
        raise AssertionError(f'{len(unknown)} seeds are unknown, harness errors or not observed')


def run_seed_list(seeds: list[int], jobs: int, out_path: pathlib.Path | None, progress: bool) -> list[dict[str, Any]]:
    if not DRIVER.is_file():
        raise SystemExit(f'the Rust driver binary is not there: {DRIVER}')
    if not os.environ.get('HORSIES_TEST_DATABASE_URL'):
        raise SystemExit('HORSIES_TEST_DATABASE_URL is not set')
    os.environ.setdefault('HORSIES_TEST_DATABASE_PREFIX', 'horsies_genrs_')
    corpus = load_entries()
    base = pathlib.Path(os.environ.get('HORSIES_GEN_OUT', '')) if os.environ.get('HORSIES_GEN_OUT') else None
    if base is not None:
        base.mkdir(parents=True, exist_ok=True)
        work = base
        cleanup = None
    else:
        cleanup = tempfile.TemporaryDirectory(prefix='horsies-genrs-')
        work = pathlib.Path(cleanup.name)
    results: list[dict[str, Any]] = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            futures = {pool.submit(outcome_of, seed, work, corpus): seed for seed in seeds}
            for future in concurrent.futures.as_completed(futures):
                seed = futures[future]
                try:
                    result = future.result()
                except Exception as failure:  # noqa: BLE001
                    result = {'seed': seed, 'mode': '?', 'outcome': 'harness_error', 'message': f'{type(failure).__name__}: {failure}'}
                results.append(result)
    finally:
        if cleanup is not None:
            cleanup.cleanup()
    results.sort(key=lambda item: item['seed'])
    if out_path is not None:
        out_path.write_text(json.dumps({'results': results}, indent=1, sort_keys=True), encoding='utf-8')
    return results


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description='Run generated seeds through the Rust driver and judge them.')
    parser.add_argument('--first', type=int, default=1)
    parser.add_argument('--last', type=int, default=1000)
    parser.add_argument('--seeds', default=None)
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--out', default=None)
    parser.add_argument('--quiet', action='store_true')
    args = parser.parse_args(argv)
    out_path = pathlib.Path(args.out) if args.out else None
    if args.seeds is not None:
        seeds = [int(part) for part in args.seeds.split(',') if part]
        results = run_seed_list(seeds, args.jobs, out_path, not args.quiet)
    else:
        results = run_seeds(args.first, args.last, args.jobs, out_path, not args.quiet)
    summary = summarize(results)
    print(json.dumps(summary, indent=2, sort_keys=True))
    bad = [item for item in results if item['outcome'] in ('unknown', 'harness_error', 'not_observed')]
    for item in bad[:20]:
        print(f"seed {item['seed']} {item['outcome']}: {item.get('message', '')[:800]}")
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
