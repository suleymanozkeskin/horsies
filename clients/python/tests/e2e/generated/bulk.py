# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs a block of seeds on the test runtime, twice, and prints what package 4 measures.

`.venv/bin/python -m tests.e2e.generated.bulk FIRST LAST` runs the seeds `FIRST` to `LAST - 1` (the seed number is the
generator input) twice. It prints: the seeds whose two observations differ (the determinism check, with the first
differing key), the differences between the model and the observation (`compare`), the harness failures, the read
defects, and the time per case. It needs `HORSIES_TEST_DATABASE_URL` and `HORSIES_TEST_DATABASE_PREFIX`.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import sys
from typing import Any

from tests.e2e.generated.case import canonical_json
from tests.e2e.generated.case_runner import CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.compare import compare
from tests.e2e.generated.generate import generate
from tests.e2e.generated.observe import observation_text


def first_difference(first: Any, second: Any, where: str = '') -> str | None:
    """The path of the first place where two JSON values differ, or `None`."""
    if isinstance(first, dict) and isinstance(second, dict):
        for key in sorted(set(first) | set(second)):
            if key not in first or key not in second:
                return f'{where}/{key} (present in one only)'
            found = first_difference(first[key], second[key], f'{where}/{key}')
            if found is not None:
                return found
        return None
    if isinstance(first, list) and isinstance(second, list):
        if len(first) != len(second):
            return f'{where} (length {len(first)} against {len(second)})'
        for index, (a, b) in enumerate(zip(first, second, strict=True)):
            found = first_difference(a, b, f'{where}[{index}]')
            if found is not None:
                return found
        return None
    return None if first == second else f'{where}: {json.dumps(first)[:120]} against {json.dumps(second)[:120]}'


async def main(first: int, last: int) -> int:
    totals: list[float] = []
    differing: list[str] = []
    for seed in range(first, last):
        case = generate(seed)
        runs = [await run_case(case), await run_case(case)]
        if not all(isinstance(r, CaseObserved) for r in runs):
            failures = [r.failure for r in runs if isinstance(r, CaseNotObserved)]
            print(f'seed {seed} HARNESS {failures}', flush=True)
            continue
        a, b = (r for r in runs if isinstance(r, CaseObserved))
        totals.extend(r.times.total for r in (a, b))
        if observation_text(a.observation) != observation_text(b.observation):
            where = first_difference(a.observation, b.observation)
            differing.append(f'seed {seed}: {where}')
            print(f'seed {seed} NOT EQUAL {where}', flush=True)
        for difference in compare(case, a.observation):
            print(
                f'seed {seed} {difference.kind} {difference.subject}: expected {json.dumps(difference.expected)[:200]}'
                f' observed {json.dumps(difference.observed)[:200]}',
                flush=True,
            )
        for defect in a.observation['read_defects']:
            print(f'seed {seed} READ DEFECT {defect["call"]} {defect["subject"]}', flush=True)
        if first == seed and False:
            print(canonical_json(case))
    print(f'cases run twice: {last - first}; not equal: {len(differing)}')
    if totals:
        print(f'seconds per case: mean {statistics.mean(totals):.2f} median {statistics.median(totals):.2f} max {max(totals):.2f}')
    return 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main(int(sys.argv[1]), int(sys.argv[2]))))
