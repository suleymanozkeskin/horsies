# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs seeds on live workers and prints the findings of the checker and the time of each case.

`python -m tests.e2e.generated.live_sweep SEED [SEED ...]` runs each seed that passes the live filter (`live_filter.plan_live`)
as a live case; a seed that does not pass prints its reason. It needs `PERENNIAL_TEST_DATABASE_URL` and
`PERENNIAL_TEST_DATABASE_PREFIX`; run one process at a time (each case starts real workers).
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses

from tests.e2e.generated.bulk import print_findings
from tests.e2e.generated.checks import judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.live_driver import LiveNotObserved, LiveObserved, run_live_case
from tests.e2e.generated.live_filter import NotLive, plan_live
from tests.e2e.generated.live_hold import PlantedBug


async def sweep(seeds: list[int], planted: PlantedBug) -> int:
    """Runs the seeds; gives the number of live cases that failed, were stuck or were not live."""
    bad = 0
    for seed in seeds:
        case = dataclasses.replace(generate(seed), runtime='live')
        verdict = plan_live(case)
        if isinstance(verdict, NotLive):
            print(f'seed {seed} NOT LIVE {verdict.reason}: {verdict.detail}', flush=True)
            bad += 1
            continue
        result = await run_live_case(verdict, planted)
        match result:
            case LiveNotObserved(failure=failure, times=times, log_tails=tails):
                print(f'seed {seed} {case.mode} STUCK {failure} ({times.total:.1f} s)\n{tails[-1500:]}', flush=True)
                bad += 1
            case LiveObserved(observation=observation, times=times, problems=problems):
                report = judge(case, observation)
                print_findings(seed, report)
                faults = len(case.faults)
                print(
                    f'seed {seed} {case.mode} faults {faults} events {len(case.events)}: '
                    f'{"FAIL " + ",".join(report.broken) if report.broken else "ok"}'
                    f' | boot {times.boot:.1f} drive {times.drive:.1f} observe {times.observe:.1f} close {times.close:.1f}'
                    f' = {times.total:.1f} s{" LEAKS " + str(problems) if problems else ""}',
                    flush=True,
                )
                bad += 1 if report.broken or problems else 0
    return bad


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('seeds', nargs='+', type=int)
    parser.add_argument('--plant', default=PlantedBug.NONE.value, choices=[b.value for b in PlantedBug])
    arguments = parser.parse_args()
    return 1 if asyncio.run(sweep(arguments.seeds, PlantedBug(arguments.plant))) else 0


if __name__ == '__main__':
    raise SystemExit(main())
