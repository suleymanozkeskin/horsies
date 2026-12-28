# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs a block of seeds on the test runtime, twice, judges each run with the checker, and prints what it finds.

`.venv/bin/python -m tests.e2e.generated.bulk FIRST LAST` runs the seeds `FIRST` to `LAST - 1` (the seed number is the
generator input) twice. For each run it prints the checker's verdict (`checks.judge`): the broken invariants and each
finding. The repeat check compares what the model decides, not the bytes of the observation: two runs of one seed agree
when they break the same invariants and the model took the same picks, except the start order of siblings (that order
is a pick, and both orders conform). It also prints the harness failures and the time per case. It needs
`PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import sys

from tests.e2e.generated.case_runner import CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.model import OrderChoice, PickChoice, EndedSetChoice


# SAFETY: `first` and `second` are decoded observation JSON values of any shape; the function checks dict and list before reading them.
def first_difference(first: object, second: object, where: str = '') -> str | None:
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


def picks_of(report: CheckReport) -> dict[str, str]:
    """The picks that the model took, except the start order of siblings, as text by key."""
    found: dict[str, str] = {}
    for point in report.choice_points:
        match point:
            case PickChoice(key=key, taken=taken):
                found[key] = taken
            case EndedSetChoice(key=key, taken=taken):
                found[key] = ','.join(sorted(taken))
            case OrderChoice():
                pass
    return found


def repeat_difference(first: CheckReport, second: CheckReport) -> str | None:
    """Why two runs of one seed disagree, or `None` when they agree (same verdict, same picks)."""
    if first.verdict() != second.verdict():
        return f'verdict {list(first.verdict())} against {list(second.verdict())}'
    a, b = picks_of(first), picks_of(second)
    if a != b:
        keys = sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k))
        return f'picks differ at {keys[:3]}'
    return None


def print_findings(seed: int, report: CheckReport) -> None:
    for finding in report.findings:
        print(
            f'seed {seed} {finding.invariant} {finding.subject}: expected {json.dumps(finding.expected, default=str)[:200]}'
            f' observed {json.dumps(finding.observed, default=str)[:200]} window {finding.window}',
            flush=True,
        )


async def main(first: int, last: int) -> int:
    totals: list[float] = []
    disagreeing: list[str] = []
    failing = 0
    for seed in range(first, last):
        case = generate(seed)
        runs = [await run_case(case), await run_case(case)]
        if not all(isinstance(r, CaseObserved) for r in runs):
            failures = [r.failure for r in runs if isinstance(r, CaseNotObserved)]
            print(f'seed {seed} HARNESS {failures}', flush=True)
            continue
        a, b = (r for r in runs if isinstance(r, CaseObserved))
        totals.extend(r.times.total for r in (a, b))
        reports = [judge(case, a.observation), judge(case, b.observation)]
        difference = repeat_difference(reports[0], reports[1])
        if difference is not None:
            disagreeing.append(f'seed {seed}: {difference}')
            print(f'seed {seed} REPEAT DIFFERS {difference}', flush=True)
        if not reports[0].passed:
            failing += 1
        print_findings(seed, reports[0])
        if reports[1].verdict() != reports[0].verdict():
            print_findings(seed, reports[1])
        print(f'seed {seed} {"FAIL " + ",".join(reports[0].broken) if reports[0].broken else "ok"}', flush=True)
    print(f'cases run twice: {last - first}; failing: {failing}; repeat differs: {len(disagreeing)}')
    if totals:
        print(f'seconds per case: mean {statistics.mean(totals):.2f} median {statistics.median(totals):.2f} max {max(totals):.2f}')
    return 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main(int(sys.argv[1]), int(sys.argv[2]))))
