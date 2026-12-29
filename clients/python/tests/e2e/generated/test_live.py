# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live sample (design 6.3, package 10): generated cases on real workers.

Each case runs on real `perennial worker` processes in a database of its own (`live_driver.run_live_case`) and is judged by the
checker of the test runtime (`checks.judge`). Needs `PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`.

`LIVE_SEEDS` is the nightly shape of the design (3 per mode) chosen by `live_night 1 700`: the cases that pass the live filter
and the test runtime, the best 3 per mode (live-only values first, then the lowest seed). The pins are a fixed landing sample;
a night chooses again from fresh seeds. A case that fails only with findings that open corpus entries know is an expected failure
of this build, as in `test_generated.py`.

The planted fault proves that the live layer can fail: a worker whose palette has no loss retry is killed while it stands at its
gate; the model expects the retry, the run ends failed, and `model_end` is the first broken invariant.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Final, get_args

import pytest
from tests.e2e.generated.case import Case, Durable, Event, Fault, KeyedStart, Mode, Record, RepeatStart, ReturnOk, RunStep, OnFailContinue, ScriptOk, Work
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.corpus import load_corpus
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.live_driver import LiveNotObserved, LiveObserved, LiveResult, run_live_case
from tests.e2e.generated.live_filter import LIVE_MODES, KillForm, LivePlan, plan_live
from tests.e2e.generated.live_hold import PlantedBug
from tests.e2e.generated.live_night import sample_digest
from tests.e2e.generated.runner import KnownFindings, classify
from tests.e2e.generated.signature import signatures_of

LIVE_SEEDS: Final[dict[Mode, tuple[int, ...]]] = {
    'isolated': (1322, 48, 119),
    'shared_async': (12, 32, 93),
    'shared_thread': (1523, 1949, 63),
    'mixed': (2400, 34, 41),
}
"""The pinned live sample: 3 seeds per mode, chosen by `live_night 1 1000` (cases that pass the live filter and the test runtime;
a kill form that no chosen case reaches yet first, then the live-only value count, then the lowest seed). Seeds 1949, 1523 and 1322 carry a worker-tree kill before the effect, a worker-tree kill after it and a child kill."""

LIVE_SAMPLE_GENERATOR_VERSION: Final[int] = 10
"""The generator version (`bounds.GEN_VERSION`) under which `LIVE_SEEDS` were chosen. A seed gives another case when the version
changes, so the pins must be chosen again (`live_night FIRST LAST --pin` prints the new pins)."""

LIVE_SAMPLE_DIGEST: Final[str] = '095352f4485c730d'
"""The digest of the pinned cases (`live_night.sample_digest`): it changes when any pinned seed gives another case, also when
the version was not bumped."""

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


def test_the_pinned_sample_was_chosen_under_the_current_generator_version() -> None:
    assert LIVE_SAMPLE_GENERATOR_VERSION == GEN_VERSION, (
        f'the generator is at version {GEN_VERSION}, the pins were chosen under {LIVE_SAMPLE_GENERATOR_VERSION}: choose them again '
        f'with `python -m tests.e2e.generated.live_night 1 1000 --pin` and set LIVE_SEEDS, LIVE_SAMPLE_GENERATOR_VERSION and '
        f'LIVE_SAMPLE_DIGEST'
    )


def test_every_pinned_seed_gives_the_case_that_it_was_chosen_for() -> None:
    digest = sample_digest([live_case(seed) for mode in LIVE_MODES for seed in LIVE_SEEDS[mode]])
    assert digest == LIVE_SAMPLE_DIGEST, (
        f'the pinned seeds give other cases (digest {digest}, pinned {LIVE_SAMPLE_DIGEST}): choose them again with '
        f'`python -m tests.e2e.generated.live_night 1 1000 --pin`'
    )


def test_the_pinned_sample_has_three_cases_of_each_mode() -> None:
    assert sorted(LIVE_SEEDS) == sorted(LIVE_MODES)
    assert all(len(seeds) == 3 for seeds in LIVE_SEEDS.values())


@pytest.mark.parametrize('mode,seed', PINNED)
def test_a_pinned_seed_is_a_live_case_of_its_mode(mode: Mode, seed: int) -> None:
    case = live_case(seed)
    assert case.mode == mode
    assert isinstance(plan_live(case), LivePlan)


def test_the_pinned_sample_reaches_every_kill_form() -> None:
    forms = {fault.form for seeds in LIVE_SEEDS.values() for seed in seeds for fault in live_plan(live_case(seed)).faults}
    assert forms == set(get_args(KillForm))


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode,seed', PINNED)
async def test_a_live_case_passes_every_invariant(mode: Mode, seed: int) -> None:
    case = live_case(seed)
    assert case.mode == mode
    judged(case, await run_live_case(live_plan(case)))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_live_case_does_not_read_the_logs_that_an_earlier_test_runtime_case_left_in_the_process() -> None:
    """A test-runtime case of the same mode runs its bodies in this process and leaves its read log in the palette; a live case
    of that mode must not judge those reads (a full run of the directory failed six pinned cases and the planted pair this way)."""
    earlier = Case(GEN_VERSION, '00000000000000c1', 'test_runtime', 'isolated', Durable('r', 1, (Record('earlier'),), ReturnOk()), (), ())
    observed = await run_case(earlier)
    assert isinstance(observed, CaseObserved), observed
    assert observed.observation['reads'], 'the earlier case must leave a read in the log'
    case = live_case(LIVE_SEEDS['isolated'][0])
    assert case.mode == 'isolated'
    judged(case, await run_live_case(live_plan(case)))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_live_keyed_start_answers_a_repeat_with_the_same_input_replayed_and_with_another_input_a_key_conflict() -> None:
    step = RunStep('queued', Work('r.s0', 'gen_task_none', (ScriptOk(),)), OnFailContinue())
    program = Durable('r', 1, (step,), ReturnOk())
    events = (Event(0, RepeatStart('r', True)), Event(1, RepeatStart('r', False)))
    case = Case(GEN_VERSION, '00000000000000c2', 'live', 'isolated', program, events, (), KeyedStart(False))
    result = await run_live_case(live_plan(case))
    assert isinstance(result, LiveObserved), result
    assert [e['outcome'] for e in result.observation['events']] == ['replayed', 'key_conflict']  # type: ignore[union-attr]  # SAFETY: the observation is a JSON object whose shape this test knows; its type does not declare the shape
    judged(case, result)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_live_case_does_not_read_the_end_hook_runs_that_an_earlier_test_runtime_case_left_in_the_process() -> None:
    """A test-runtime case with an end hook runs the hook task in this process and leaves its run in the hook log of the
    palette; a live case of that mode must not read that run (it belongs to another database: `app.attempts` answers
    `RUN_NOT_FOUND_MAY_STILL_COMMIT` and the live run gives no observation)."""
    work = Work('r.s0', 'gen_task_none', (ScriptOk(),), hook=True)
    body = (RunStep('queued', work, OnFailContinue()),)
    earlier = Case(GEN_VERSION, '00000000000000c2', 'test_runtime', 'isolated', Durable('r', 1, body, ReturnOk()), (), ())
    observed = await run_case(earlier)
    assert isinstance(observed, CaseObserved), observed
    assert 'r.s0.hook' in observed.observation['works'], 'the earlier case must leave an end hook run in the log'
    case = live_case(LIVE_SEEDS['isolated'][0])
    assert case.mode == 'isolated'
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
    # Each run has its own database and its own workers, and waits up to two recovery passes (30 s each) for the lost attempt.
    # So the two waits pass at the same time.
    async with asyncio.TaskGroup() as both:
        control_run = both.create_task(run_live_case(plan))
        planted_run = both.create_task(run_live_case(plan, PlantedBug.NO_LOSS_RETRY))
    control, planted = control_run.result(), planted_run.result()
    assert isinstance(control, LiveObserved), control
    control_report = judge(case, control.observation)
    assert control_report.passed, format_report(control_report)
    assert isinstance(planted, LiveObserved), planted
    report = judge(case, planted.observation)
    assert not report.passed
    assert report.broken[0] == 'model_end', format_report(report)
    assert planted.observation['works']['r.s0']['view'] == {'class': 'system_failure', 'code': 'ATTEMPT_LOST_WITH_WORKER'}  # type: ignore[index]  # SAFETY: the observation is a JSON object whose shape this test knows; its type does not declare the shape
