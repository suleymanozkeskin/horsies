# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-03, the other members of a first wait: with `STOP` the wait answers when the slow step has ended, after the
signal, after the time bound, and through the kill of two workers; with `LET_RUN` the body goes on beside the slow step."""

from __future__ import annotations

from datetime import timedelta
from typing import Final, Never

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import child_ref, start_workflow, wait_body_started, wait_effects, wait_end
from tests.e2e.scenarios.helpers_g import pass_database_time, pids_of
from tests.e2e.scenarios.helpers_i import RECOVERED_WORK_BOUND
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name
from tests.e2e.scenarios.programs.raced_waits import (
    FOLLOW,
    SAW_STOP,
    SHORT_WINDOW,
    SLOW,
    WIND_DOWN,
    Decided,
    EndsBy,
    Program,
    Raced,
    RaceIn,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
LABEL: Final = 'R1'
STOP_SEEN: Final = f'{LABEL}:{horsies.CancelCause.STOPPED_BY_WORKFLOW_CODE.value}'
"""The key of the effect `saw_stop`: the slow body saw a stop request with the cause of a step that workflow code stopped."""
ANSWERS: Final = {EndsBy.SIGNAL: 'SIGNAL go', EndsBy.TIME: 'TIME'}
SLOW_STEP: Final = 1
STILL_SPAN: Final = timedelta(seconds=3)
"""How long the slow step is held at one place while the test looks at the body. The step `follow` starts within a claim of
the queue after the wait answers, so a body that does not wait for the end of the slow step starts it in this time."""

STOPPED_JOURNAL: Final = [
    horsies.StepKind.TASK, horsies.StepKind.WAIT_FOR_FIRST, horsies.StepKind.STOP_STEPS, horsies.StepKind.TASK,
]
LET_RUN_JOURNAL: Final = [horsies.StepKind.TASK, horsies.StepKind.WAIT_FOR_FIRST, horsies.StepKind.TASK]


def _locator(mode: Mode) -> str:
    return f'tests.e2e.scenarios.programs.raced_waits:app_{mode.value}'


async def _start_race(
    app: horsies.AsyncHorsies, prog: Program, ends_by: EndsBy, others: horsies.OtherMembers, url: str
) -> horsies.DurableRunRef[RaceIn, Raced, Never]:
    """Starts the race, waits until the slow body stands at its gate, and sends the signal when the signal ends the wait."""
    run = await start_workflow(app, prog.race, RaceIn(label=LABEL, ends_by=ends_by, others=others))
    await wait_body_started(url, SLOW, {LABEL}, what='the slow body at its gate')
    match ends_by:
        case EndsBy.SIGNAL:
            signaled = await app.signal(run, Decided(choice='go'))
            assert isinstance(signaled, horsies.Signaled), signaled
        case EndsBy.TIME:
            pass
    return run


async def _check_body_waits_for_the_stopped_step(
    app: horsies.AsyncHorsies, run: horsies.DurableRunRef[RaceIn, Raced, Never], url: str
) -> None:
    """The slow body saw its stop request and has not ended: the wait has ended, its stop is recorded and open, and the
    body did not go on."""
    await wait_effects(url, SAW_STOP, {STOP_SEEN}, what='the slow body saw the stop request')
    steps = await inv.steps(app, run)
    assert [step.kind for step in steps] == STOPPED_JOURNAL[:3], steps
    assert isinstance(steps[1], horsies.StepEnded), f'the wait has not ended when its stop is recorded: {steps[1]}'
    assert isinstance(steps[2], horsies.StepOpen), f'the stop ended while the stopped body runs: {steps[2]}'
    assert ledger.body_starts(url, FOLLOW) == []


async def _slow_ref(
    app: horsies.AsyncHorsies, prog: Program, run: horsies.DurableRunRef[RaceIn, Raced, Never]
) -> horsies.TaskRunRef[Label, Done, Never]:
    return await child_ref(app, run, SLOW_STEP, prog.slow)


async def _check_slow_step_stopped(
    app: horsies.AsyncHorsies, prog: Program, run: horsies.DurableRunRef[RaceIn, Raced, Never], url: str
) -> horsies.AttemptEnded:
    """The slow step ended cancelled by workflow code, by every read, in one attempt that ended before `follow` started.
    Gives that attempt."""
    slow = await _slow_ref(app, prog, run)
    step = await app.step(run, SLOW_STEP, prog.slow)
    assert isinstance(step, horsies.Found), step
    for outcome in (step.value.outcome, await app.wait(slow, max_wait=timedelta(0))):
        assert isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.Cancelled), outcome
        assert outcome.reason.code is horsies.CancelCause.STOPPED_BY_WORKFLOW_CODE, outcome
    state = await app.state(slow)
    assert isinstance(state, horsies.Found), state
    assert state.value.state == horsies.RunEnded(end=horsies.RunEndKind.CANCELLED), state
    attempts = await inv.attempts(app, slow)
    assert len(attempts) == 1, attempts
    attempt = attempts[0]
    assert isinstance(attempt, horsies.AttemptEnded), attempt
    assert isinstance(attempt.end, horsies.AttemptCancelled), attempt
    assert attempt.end.cause is horsies.CancelCause.STOPPED_BY_WORKFLOW_CODE, attempt
    went_on = ledger.start_times(url, FOLLOW)[LABEL][0]
    assert attempt.end.ended_at <= went_on, f'the body went on at {went_on}, before the slow step ended: {attempt}'
    return attempt


async def _check_end(
    app: horsies.AsyncHorsies,
    prog: Program,
    run: horsies.DurableRunRef[RaceIn, Raced, Never],
    url: str,
    *,
    answer: str,
    journal: list[horsies.StepKind],
) -> horsies.TaskRunRef[Label, Done, Never]:
    """The race ended with `answer` and the steps of `journal`, each recorded ended once; its attempts are the body starts
    of the ledger. Gives the run of `follow`."""
    end = await wait_end(app, run)
    assert end == horsies.Completed(Raced(answer=answer)), end
    await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)
    await check_fresh_app_reads(prog.definitions, url, [(run, end)])
    steps = await inv.steps(app, run)
    assert [step.kind for step in steps] == journal, steps
    assert all(isinstance(step, horsies.StepEnded) for step in steps), steps
    follow = await child_ref(app, run, len(journal), prog.follow)
    slow = await _slow_ref(app, prog, run)
    await check_attempts_match_ledger(app, url, {(SLOW, LABEL): slow, (FOLLOW, LABEL): follow})
    await inv.check_no_stuck_run(app)
    return follow


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('ends_by', [pytest.param(ends_by, id=ends_by.value.lower()) for ends_by in EndsBy])
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_03_a_first_wait_that_stops_the_others_answers_when_the_slow_step_has_ended(
    scenario: Scenario, mode: Mode, ends_by: EndsBy
) -> None:
    prog, url = program(mode), scenario.url
    worker = scenario.workers.start(_locator(mode), name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        run = await _start_race(app, prog, ends_by, horsies.OtherMembers.STOP, url)

        # The stopped body still runs, so the body of the race stands in its wait.
        await _check_body_waits_for_the_stopped_step(app, run, url)
        await pass_database_time(app, STILL_SPAN, 'the stopped body winds down')
        await _check_body_waits_for_the_stopped_step(app, run, url)

        # The stopped body ends: the wait answers, and the body goes on. The gate of the slow effect opens too late.
        ledger.open_gate(url, gate_name(WIND_DOWN, LABEL))
        await wait_body_started(url, FOLLOW, {LABEL}, what='the body after the wait')
        ledger.open_gate(url, gate_name(SLOW, LABEL))
        ledger.open_gate(url, gate_name(FOLLOW, LABEL))
        await _check_end(app, prog, run, url, answer=ANSWERS[ends_by], journal=STOPPED_JOURNAL)
        await _check_slow_step_stopped(app, prog, run, url)
        wait = (await inv.steps(app, run))[1]
        match ends_by:
            case EndsBy.TIME:
                assert wait.ended_at - wait.recorded_at >= SHORT_WINDOW, wait
            case EndsBy.SIGNAL:
                pass
        inv.check_effects_once(url, {SAW_STOP: {STOP_SEEN}, FOLLOW: {LABEL}})
        inv.check_body_starts(url, {(SLOW, LABEL): 1, (FOLLOW, LABEL): 1})


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_03_a_first_wait_that_lets_the_others_run_goes_on_beside_the_slow_step(
    scenario: Scenario, mode: Mode
) -> None:
    prog, url = program(mode), scenario.url
    worker = scenario.workers.start(_locator(mode), name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        run = await _start_race(app, prog, EndsBy.SIGNAL, horsies.OtherMembers.LET_RUN, url)

        # The body goes on while the slow step stands at its gate, and nothing asks the step to stop.
        await wait_body_started(url, FOLLOW, {LABEL}, what='the body after the wait')
        await pass_database_time(app, STILL_SPAN, 'the slow step runs beside the body')
        steps = await inv.steps(app, run)
        assert [step.kind for step in steps] == LET_RUN_JOURNAL, steps
        assert isinstance(steps[0], horsies.StepOpen) and isinstance(steps[2], horsies.StepOpen), steps
        assert ledger.effects(url) == []

        # The slow step applies its effect and completes while `follow` still stands at its gate.
        ledger.open_gate(url, gate_name(SLOW, LABEL))
        slow = await _slow_ref(app, prog, run)
        assert await wait_end(app, slow) == horsies.Completed(Done(stage=SLOW, label=LABEL))
        inv.check_effects_once(url, {SLOW: {LABEL}})

        ledger.open_gate(url, gate_name(FOLLOW, LABEL))
        await _check_end(app, prog, run, url, answer=ANSWERS[EndsBy.SIGNAL], journal=LET_RUN_JOURNAL)
        inv.check_effects_once(url, {SLOW: {LABEL}, FOLLOW: {LABEL}})
        inv.check_body_starts(url, {(SLOW, LABEL): 1, (FOLLOW, LABEL): 1})


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_03_a_first_wait_that_stops_the_others_keeps_its_answer_and_its_stop_through_worker_kills(
    scenario: Scenario, mode: Mode
) -> None:
    """The first kill is after the end of the wait and before its answer: the stopped body winds down. The second kill is
    after the answer and before the end of the body."""
    prog, url = program(mode), scenario.url
    first = scenario.workers.start(_locator(mode), name='w1')
    async with open_app(prog.definitions, url) as app:
        first_id = await live_worker_id(app, first.pid)
        run = await _start_race(app, prog, EndsBy.SIGNAL, horsies.OtherMembers.STOP, url)
        await _check_body_waits_for_the_stopped_step(app, run, url)
        first.kill_tree()

        # Another worker ends the lost attempt as stopped, with no retry, and only then the body goes on. The gates of the
        # slow body are open, so an attempt that ran again would apply its effect.
        ledger.open_gate(url, gate_name(SLOW, LABEL))
        ledger.open_gate(url, gate_name(WIND_DOWN, LABEL))
        second = scenario.workers.start(_locator(mode), name='w2')
        second_id = await live_worker_id(app, second.pid)

        async def follow_stands_on_second() -> bool | None:
            return True if any(s.pid in pids_of(second) for s in ledger.body_starts(url, FOLLOW)) else None

        await wait_until(follow_stands_on_second, bound=RECOVERED_WORK_BOUND, what='the body goes on with the second worker')
        lost = await _check_slow_step_stopped(app, prog, run, url)
        assert lost.worker == first_id, lost
        second.kill_tree()

        # The third worker replays the ended wait and its ended stop, runs `follow` again, and ends the run.
        third = scenario.workers.start(_locator(mode), name='w3')
        third_id = await live_worker_id(app, third.pid)
        ledger.open_gate(url, gate_name(FOLLOW, LABEL))
        await wait_end(app, run, bound=RECOVERED_WORK_BOUND)
        follow = await _check_end(app, prog, run, url, answer=ANSWERS[EndsBy.SIGNAL], journal=STOPPED_JOURNAL)
        assert await _check_slow_step_stopped(app, prog, run, url) == lost
        attempts = await inv.attempts(app, follow)
        assert inv.check_lost_then_retried(attempts, worker=second_id, subject=FOLLOW) == 1, attempts
        assert len(attempts) == 2 and attempts[1].worker == third_id, attempts
        inv.check_tokens_grow(url, FOLLOW, attempts_by_key={LABEL: attempts})
        await inv.check_lost_wake_ups_on(app, run, {first_id, second_id}, require_loss=False)
        inv.check_effects_once(url, {SAW_STOP: {STOP_SEEN}, FOLLOW: {LABEL}})
        inv.check_body_starts(url, {(SLOW, LABEL): 1, (FOLLOW, LABEL): 2})
