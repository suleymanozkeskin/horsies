# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live sample (design 6.3, package 10): generated cases on real workers.

Each case runs on real `horsies worker` processes in a database of its own (`live_driver.run_live_case`) and is judged by the
checker of the test runtime (`checks.judge`). Needs `HORSIES_TEST_DATABASE_URL` and `HORSIES_TEST_DATABASE_PREFIX`.

`LIVE_SEEDS` is the nightly shape of the design (3 per mode) chosen by `live_night 1 700`: the cases that pass the live filter
and the test runtime, the best 3 per mode (live-only values first, then the lowest seed). The pins are a fixed landing sample;
a night chooses again from fresh seeds. A case that fails only with findings that open corpus entries know is an expected failure
of this build, as in `test_generated.py`.

The planted fault proves that the live layer can fail: a worker whose palette has no loss retry is killed while it stands at its
gate; the model expects the retry, the run ends failed, and `model_end` is the first broken invariant.
"""

from __future__ import annotations

import dataclasses
from typing import Final

import pytest
from tests.e2e.generated.case import Case, Durable, Fault, Mode, ReturnOk, RunStep, OnFailContinue, ScriptOk, Work
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.corpus import load_corpus
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.live_driver import LiveNotObserved, LiveObserved, LiveResult, run_live_case
from tests.e2e.generated.live_filter import LIVE_MODES, LivePlan, plan_live
from tests.e2e.generated.live_hold import PlantedBug
from tests.e2e.generated.runner import KnownFindings, classify
from tests.e2e.generated.signature import signatures_of

LIVE_SEEDS: Final[dict[Mode, tuple[int, ...]]] = {
    'isolated': (3, 142, 200),
    'shared_async': (11, 48, 63),
    'shared_thread': (360, 64, 80),
    'mixed': (19, 83, 160),
}
"""The pinned live sample: 3 seeds per mode (from `live_night 1 700`). Seeds 360 and 19 carry a fault (a worker-tree kill and a
child kill)."""

PINNED: Final[tuple[tuple[Mode, int], ...]] = tuple((mode, seed) for mode in LIVE_MODES for seed in LIVE_SEEDS[mode])


def live_case(seed: int) -> Case:
    return dataclasses.replace(generate(seed), runtime='live')


def live_plan(case: Case) -> LivePlan:
    verdict = plan_live(case)
    assert isinstance(verdict, LivePlan), f'seed {case.seed} is not a live case: {verdict}'
    return verdict


def fail_with_tails(case: Case, result: LiveNotObserved) -> None:
    pytest.fail(f'seed {case.seed}: the live run gave no observation: {result.failure}\n{result.log_tails}\n{listing(case)}', pytrace=False)


def judged(case: Case, result: LiveResult) -> None:
    """Passes on a clean report; an expected failure on known findings; fails otherwise."""
    match result:
        case LiveNotObserved():
            fail_with_tails(case, result)
        case LiveObserved(problems=problems) if problems:
            pytest.fail(f'seed {case.seed}: {problems}', pytrace=False)
        case LiveObserved(observation=observation):
            report = judge(case, observation)
            if report.passed:
                return
            match classify(signatures_of(report), load_corpus()):
                case KnownFindings(names=names):
                    pytest.xfail(f'known finding of this build (corpus {", ".join(names)}): {report.broken}')
                case _:
                    pytest.fail(f'{format_report(report)}\n{listing(case)}', pytrace=False)


def test_the_pinned_sample_has_three_cases_of_each_mode() -> None:
    assert sorted(LIVE_SEEDS) == sorted(LIVE_MODES)
    assert all(len(seeds) == 3 for seeds in LIVE_SEEDS.values())


@pytest.mark.parametrize('mode,seed', PINNED)
def test_a_pinned_seed_is_a_live_case_of_its_mode(mode: Mode, seed: int) -> None:
    case = live_case(seed)
    assert case.mode == mode
    assert isinstance(plan_live(case), LivePlan)


def test_the_pinned_sample_reaches_a_worker_tree_kill_and_a_child_kill() -> None:
    forms = {fault.form for seeds in LIVE_SEEDS.values() for seed in seeds for fault in live_plan(live_case(seed)).faults}
    assert forms == {'kill_worker_tree_after_effect', 'kill_child_before_effect'}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode,seed', PINNED)
async def test_a_live_case_passes_every_invariant(mode: Mode, seed: int) -> None:
    case = live_case(seed)
    assert case.mode == mode
    judged(case, await run_live_case(live_plan(case)))


def planted_case() -> Case:
    """One step on a task that retries a process loss; a kill takes its attempt after the effect (the crash point
    `BEFORE_END_COMMIT`), so the model expects a lost attempt, a retry and a completed run."""
    work = Work('r.s0', 'gen_task_loss', (ScriptOk(),))
    program = Durable('r', 1, (RunStep('queued', work, OnFailContinue()),), ReturnOk())
    return Case(3, '00000000000000b1', 'live', 'isolated', program, (), (Fault(0, 'BEFORE_END_COMMIT'),))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_kill_with_no_loss_retry_breaks_model_end_first_and_the_same_kill_with_the_retry_passes() -> None:
    case = planted_case()
    plan = live_plan(case)
    control = await run_live_case(plan)
    assert isinstance(control, LiveObserved), control
    control_report = judge(case, control.observation)
    assert control_report.passed, format_report(control_report)
    planted = await run_live_case(plan, PlantedBug.NO_LOSS_RETRY)
    assert isinstance(planted, LiveObserved), planted
    report = judge(case, planted.observation)
    assert not report.passed
    assert report.broken[0] == 'model_end', format_report(report)
    assert planted.observation['works']['r.s0']['view'] == {'class': 'system_failure', 'code': 'ATTEMPT_LOST_WITH_WORKER'}  # type: ignore[index]
