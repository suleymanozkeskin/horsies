# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live sample of a night (design 6.3): which seeds run on live workers, and what they show.

`python -m tests.e2e.generated.live_night FIRST LAST [--per-mode N] [--run]` takes the seeds `FIRST` to `LAST - 1`, keeps those
that pass the live filter and the test runtime, chooses `N` per mode (`choose_live_cases`, default 3, the nightly set of the
design), prints the chosen seeds and, with `--run`, runs each of them live and prints the findings and the time of each.
It needs `HORSIES_TEST_DATABASE_URL` and `HORSIES_TEST_DATABASE_PREFIX`.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses

from tests.e2e.generated.bulk import print_findings
from tests.e2e.generated.case import Case
from tests.e2e.generated.checks import judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.live_driver import LiveNotObserved, LiveObserved, run_live_case
from tests.e2e.generated.live_filter import Candidate, LivePlan, NotLive, choose_live_cases, plan_live
from tests.e2e.generated.runner import Passed, judge_case

NIGHTLY_PER_MODE = 3
"""Live cases per mode in a nightly set: design 6.1."""


async def candidates_of(seeds: range) -> list[Candidate]:
    """The cases of `seeds` that pass the live filter, each with its verdict on the test runtime."""
    found: list[Candidate] = []
    for seed in seeds:
        case = generate(seed)
        live_case = dataclasses.replace(case, runtime='live')
        plan = plan_live(live_case)
        if isinstance(plan, NotLive):
            continue
        judged = await judge_case(case)
        found.append(Candidate(plan, isinstance(judged, Passed)))
    return found


def plan_of_case(case: Case) -> LivePlan:
    plan = plan_live(case)
    assert isinstance(plan, LivePlan), f'seed {case.seed}: {plan}'
    return plan


async def run_chosen(chosen: tuple[Case, ...]) -> int:
    """Runs the chosen cases live; gives the number that failed or were stuck."""
    bad = 0
    for case in chosen:
        result = await run_live_case(plan_of_case(case))
        match result:
            case LiveNotObserved(failure=failure, times=times, log_tails=tails):
                print(f'seed {case.seed} {case.mode} STUCK {failure} ({times.total:.1f} s)\n{tails[-1500:]}', flush=True)
                bad += 1
            case LiveObserved(observation=observation, times=times, problems=problems):
                report = judge(case, observation)
                print_findings(int(case.seed, 16), report)
                print(
                    f'seed {case.seed} {case.mode} faults {len(case.faults)} events {len(case.events)}: '
                    f'{"FAIL " + ",".join(report.broken) if report.broken else "ok"} | {times.total:.1f} s',
                    flush=True,
                )
                bad += 1 if report.broken or problems else 0
    return bad


async def night(first: int, last: int, per_mode: int, run: bool) -> int:
    chosen = choose_live_cases(await candidates_of(range(first, last)), per_mode)
    for case in chosen:
        print(f'chosen {int(case.seed, 16)} {case.mode} faults {len(case.faults)}', flush=True)
    return await run_chosen(chosen) if run else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('first', type=int)
    parser.add_argument('last', type=int)
    parser.add_argument('--per-mode', type=int, default=NIGHTLY_PER_MODE)
    parser.add_argument('--run', action='store_true')
    arguments = parser.parse_args()
    return 1 if asyncio.run(night(arguments.first, arguments.last, arguments.per_mode, arguments.run)) else 0


if __name__ == '__main__':
    raise SystemExit(main())
