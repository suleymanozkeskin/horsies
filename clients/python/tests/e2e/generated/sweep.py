# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs a block of seeds once (or `--times K` times each) on the test runtime and prints the findings of the checker.

`.venv/bin/python -m tests.e2e.generated.sweep FIRST LAST [--times K]` runs the seeds `FIRST` to `LAST - 1`. A seed that runs
more than once is a determinism probe: the verdicts of its runs are compared (`bulk.repeat_difference`). One line per
finding, one line per seed. It needs `PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`. Use one process per
block of seeds to run blocks side by side: each case has its own database.
"""

from __future__ import annotations

import argparse
import asyncio

from tests.e2e.generated.bulk import print_findings, repeat_difference
from tests.e2e.generated.case_runner import CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, judge
from tests.e2e.generated.case import Case, parse_case
from tests.e2e.generated.generate import generate


async def sweep(first: int, last: int, times: int, case_text: str | None = None) -> int:
    """Runs the seeds (or the case of `case_text`); gives the number of cases that failed or were not observed."""
    bad = 0
    for seed in range(first, last):
        case: Case = generate(seed) if case_text is None else parse_case(case_text)
        reports: list[CheckReport] = []
        for _ in range(times):
            ran = await run_case(case)
            match ran:
                case CaseNotObserved(failure=failure):
                    print(f'seed {seed} HARNESS {failure}', flush=True)
                case CaseObserved(observation=observation):
                    reports.append(judge(case, observation))
        if not reports:
            bad += 1
            continue
        for report in reports[:1]:
            print_findings(seed, report)
        for other in reports[1:]:
            difference = repeat_difference(reports[0], other)
            if difference is not None:
                print(f'seed {seed} REPEAT DIFFERS {difference}', flush=True)
        broken = reports[0].broken
        print(f'seed {seed} {"FAIL " + ",".join(broken) if broken else "ok"}', flush=True)
        bad += 1 if broken else 0
    print(f'seeds {first} to {last - 1}: {bad} failing or not observed', flush=True)
    return bad


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('first', type=int)
    parser.add_argument('last', type=int)
    parser.add_argument('--times', type=int, default=1)
    parser.add_argument('--case', default=None, help='a case text file; runs it instead of the seed (FIRST and LAST give one run)')
    arguments = parser.parse_args()
    case_text: str | None = None
    if arguments.case is not None:
        with open(arguments.case, encoding='utf-8') as case_file:
            case_text = case_file.read()
    asyncio.run(sweep(arguments.first, arguments.last, arguments.times, case_text))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
