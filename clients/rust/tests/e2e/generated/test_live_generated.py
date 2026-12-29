"""Runs the pinned live sample of generated cases through the Rust driver on live workers and judges it."""

from __future__ import annotations

import argparse
import dataclasses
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
# as `tests.e2e.generated`, so the import root is clients/python. PERENNIAL_GEN_PYTHON_ROOT names another checkout of the
# repository to read that layer from (read-only) until the layer lands in this tree.
PYTHON_ROOT = pathlib.Path(os.environ.get('PERENNIAL_GEN_PYTHON_ROOT', str(WORKTREE)))
PYTHON_IMPORT_ROOT = PYTHON_ROOT / 'clients' / 'python'
PYTHON_GENERATED = PYTHON_IMPORT_ROOT / 'tests' / 'e2e' / 'generated'
if str(PYTHON_IMPORT_ROOT) not in sys.path:
    sys.path.insert(0, str(PYTHON_IMPORT_ROOT))

from tests.e2e.generated.case import Case, Mode, canonical_json, parse_case  # noqa: E402
from tests.e2e.generated.checks import format_report, judge  # noqa: E402
from tests.e2e.generated.corpus import known_open_signatures, load_corpus  # noqa: E402
from tests.e2e.generated.generate import generate  # noqa: E402
from tests.e2e.generated.live_filter import LivePlan, plan_live  # noqa: E402
from tests.e2e.generated.live_pins import read_pinned_seeds  # noqa: E402
from tests.e2e.generated.signature import signatures_of  # noqa: E402

DRIVER = pathlib.Path(os.environ.get('PERENNIAL_GEN_DRIVER', str(WORKTREE / 'target' / 'debug' / 'generated-driver')))
WORKER = pathlib.Path(os.environ.get('PERENNIAL_GEN_WORKER', str(WORKTREE / 'target' / 'debug' / 'generated-worker')))
RUST_CORPUS = HERE / 'corpus'


def pinned_seeds() -> dict[str, tuple[int, ...]]:
    found: dict[str, list[int]] = {}
    for mode, seed in read_pinned_seeds():
        found.setdefault(mode, []).append(seed)
    return {mode: tuple(seeds) for mode, seeds in found.items()}


LIVE_SEEDS: dict[str, tuple[int, ...]] = pinned_seeds()


def load_entries():
    from tests.e2e.generated.corpus import CorpusEntry, load_corpus

    entries = list(load_corpus(PYTHON_GENERATED / 'corpus'))
    if RUST_CORPUS.is_dir():
        entries.extend(load_corpus(RUST_CORPUS))
    return tuple(entries)


def live_case(seed: int) -> Case:
    return dataclasses.replace(generate(seed), runtime='live')


def plan_json(plan: LivePlan) -> dict[str, Any]:
    return {
        'faults': [
            {
                'case_index': fault.case_index,
                'point': fault.point,
                'path': fault.path,
                'form': fault.form,
                'stage': fault.stage,
            }
            for fault in plan.faults
        ],
        'held_gates': sorted([list(gate) for gate in plan.held_gates]),
    }


def run_live_seed(seed: int, corpus) -> dict[str, Any]:
    case = live_case(seed)
    verdict = plan_live(case)
    if not isinstance(verdict, LivePlan):
        return {'seed': seed, 'mode': case.mode, 'outcome': 'not_live', 'message': repr(verdict)}
    os.environ.setdefault('PERENNIAL_GEN_WORKER', str(WORKER))
    with tempfile.TemporaryDirectory(prefix='perennial-genrs-livecase-') as folder:
        folder_path = pathlib.Path(folder)
        case_path = folder_path / 'case.json'
        plan_path = folder_path / 'plan.json'
        obs_path = folder_path / 'observation.json'
        case_path.write_text(canonical_json(case), encoding='utf-8')
        plan_path.write_text(json.dumps(plan_json(verdict)), encoding='utf-8')
        started = time.monotonic()
        try:
            done = subprocess.run(
                [str(DRIVER), '--case', str(case_path), '--live-plan', str(plan_path), '--out', str(obs_path)],
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return {'seed': seed, 'mode': case.mode, 'outcome': 'harness_error', 'message': 'live driver timeout'}
        seconds = time.monotonic() - started
        if done.returncode != 0:
            return {
                'seed': seed,
                'mode': case.mode,
                'outcome': 'harness_error',
                'message': f'live driver exit {done.returncode}: {done.stderr[-2000:]}',
                'seconds': seconds,
            }
        data = json.loads(obs_path.read_text(encoding='utf-8'))
        if 'not_observed' in data:
            return {
                'seed': seed,
                'mode': case.mode,
                'outcome': 'not_observed',
                'message': json.dumps(data['not_observed'], sort_keys=True),
                'seconds': seconds,
            }
        report = judge(case, data)
        if report.passed:
            return {'seed': seed, 'mode': case.mode, 'outcome': 'passed', 'seconds': seconds}
        signatures = signatures_of(report)
        known = known_open_signatures(corpus)
        new = tuple(signature for signature in signatures if signature not in known)
        names = tuple(
            entry.name for entry in corpus if entry.status == 'open' and any(s in entry.known for s in signatures)
        )
        result: dict[str, Any] = {
            'seed': seed,
            'mode': case.mode,
            'outcome': 'unknown' if new else 'known',
            'names': list(names),
            'broken': list(report.broken),
            'signatures': [signature.text() for signature in signatures],
            'message': format_report(report),
            'seconds': seconds,
        }
        return result


def test_pinned_live_sample() -> None:
    corpus = load_entries()
    results = []
    for mode, seeds in LIVE_SEEDS.items():
        for seed in seeds:
            result = run_live_seed(seed, corpus)
            results.append(result)
            print(mode, seed, result['outcome'], result.get('message', '')[:300], flush=True)
    bad = [item for item in results if item['outcome'] not in ('passed', 'known')]
    if bad:
        raise AssertionError(f'{len(bad)} live sample cases failed')


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', default=None)
    parser.add_argument('--seed', type=int, default=None)
    args = parser.parse_args(argv)
    corpus = load_entries()
    seeds: list[int] = []
    if args.seed is not None:
        seeds = [args.seed]
    else:
        for mode, mode_seeds in LIVE_SEEDS.items():
            if args.mode is None or args.mode == mode:
                seeds.extend(mode_seeds)
    bad = 0
    for seed in seeds:
        result = run_live_seed(seed, corpus)
        print(json.dumps(result, sort_keys=True)[:1500], flush=True)
        if result['outcome'] not in ('passed', 'known'):
            bad += 1
    return 1 if bad else 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
