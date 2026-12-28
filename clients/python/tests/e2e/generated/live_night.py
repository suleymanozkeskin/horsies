# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live sample of a night (design 6.3): which seeds run on live workers, and what they show.

`python -m tests.e2e.generated.live_night FIRST LAST [--per-mode N] [--run] [--pin]` takes the seeds `FIRST` to `LAST - 1`, keeps those
that pass the live filter and the test runtime, chooses `N` per mode (`choose_live_cases`, default 3, the nightly set of the
design), prints the chosen seeds and, with `--run`, runs each of them live and prints the findings and the time of each. With `--pin` it
also prints the text that pins the sample in `test_live` (the seeds, the generator version and the digest of the cases).
It needs `PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import hashlib
from collections.abc import Sequence

from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.bulk import print_findings
from tests.e2e.generated.case import Case, case_hash
from tests.e2e.generated.checks import judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.live_driver import LiveNotObserved, LiveObserved, run_live_case
from tests.e2e.generated.live_filter import LIVE_MODES, Candidate, LivePlan, NotLive, choose_live_cases, plan_live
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


def sample_digest(cases: Sequence[Case]) -> str:
    """The digest of the cases of a pinned sample, in the order given: it changes when any of them changes."""
    joined = ','.join(case_hash(case) for case in cases)
    return hashlib.sha256(joined.encode('ascii')).hexdigest()[:16]


def pin_text(chosen: tuple[Case, ...]) -> str:
    """The text to paste into `test_live`: the pins by mode, the generator version and the digest."""
    lines = ['LIVE_SEEDS = {']
    for mode in LIVE_MODES:
        seeds = ', '.join(str(int(case.seed, 16)) for case in chosen if case.mode == mode)
        lines.append(f"    '{mode}': ({seeds},),")
    lines.append('}')
    lines.append(f'LIVE_SAMPLE_GENERATOR_VERSION = {GEN_VERSION}')
    lines.append(f"LIVE_SAMPLE_DIGEST = '{sample_digest([dataclasses.replace(c, runtime='live') for c in chosen])}'")
    return '\n'.join(lines)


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


async def night(first: int, last: int, per_mode: int, run: bool, pin: bool) -> int:
    chosen = choose_live_cases(await candidates_of(range(first, last)), per_mode)
    for case in chosen:
        print(f'chosen {int(case.seed, 16)} {case.mode} faults {len(case.faults)}', flush=True)
    if pin:
        print(pin_text(chosen), flush=True)
    return await run_chosen(chosen) if run else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('first', type=int)
    parser.add_argument('last', type=int)
    parser.add_argument('--per-mode', type=int, default=NIGHTLY_PER_MODE)
    parser.add_argument('--run', action='store_true')
    parser.add_argument('--pin', action='store_true', help='print the pins, the generator version and the digest for test_live')
    arguments = parser.parse_args()
    return 1 if asyncio.run(night(arguments.first, arguments.last, arguments.per_mode, arguments.run, arguments.pin)) else 0


if __name__ == '__main__':
    raise SystemExit(main())
