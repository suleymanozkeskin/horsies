# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tests of the driver and the observation (package 4). They run on the test runtime and need the test database."""

from __future__ import annotations

import dataclasses
from datetime import timedelta

import perennial
import pytest
from tests.e2e.generated import case_runner, driver
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    Graph,
    StartChild,
    StartStep,
    StartStepList,
    Case,
    Durable,
    Event,
    Fault,
    ReturnOk,
    RunStep,
    ScriptOk,
    Send,
    SendSignal,
    Sleep,
    StartRun,
    Work,
    ArrivalMember,
    OnFailContinue,
    WaitFirst,
)
from tests.e2e.generated.case_runner import CASE_DATABASE, CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.observe import observation_text
from tests.e2e.generated.palette import Palette
from tests.e2e.generated.runs import EngineFailure
from tests.e2e.generated.test_model_review import (
    child_graph_started_after_a_retry,
    child_graph_that_its_parent_cancels,
    second_step_of_a_child,
    step_queued_after_a_retry,
)
from tests.e2e.generated.validate import iter_runs
from tests.e2e.generated.views import JsonObject


def _durable_case(body: tuple[object, ...], events: tuple[Event, ...] = (), faults: tuple[Fault, ...] = ()) -> Case:
    program = Durable(path='r', version=1, body=body, ending=ReturnOk())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    return Case(GEN_VERSION, '00000000000000ff', 'test_runtime', 'shared_async', program, events, faults)


def _work(path: str) -> Work:
    return Work(path=path, palette_task='gen_task_none', script=(ScriptOk(),))


async def _observed(case: Case) -> CaseObserved:
    result = await run_case(case)
    assert isinstance(result, CaseObserved), result
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize('units', [1, 2, 3, 4])
async def test_a_timer_of_k_units_made_in_the_first_window_fires_in_window_k(units: int) -> None:
    observed = await _observed(_durable_case((Sleep(units=units),)))
    assert observed.observation['runs']['r']['end']['end'] == 'COMPLETED'
    assert [w.window for w in observed.driven.windows] == list(range(units + 1))
    _assert_judged(_durable_case((Sleep(units=units),)), observed.observation)


@pytest.mark.asyncio
async def test_a_timer_made_in_a_later_window_fires_k_windows_after_it() -> None:
    case = _durable_case((Sleep(units=2), Sleep(units=3)))
    observed = await _observed(case)
    assert [w.window for w in observed.driven.windows] == list(range(6))
    _assert_judged(case, observed.observation)


@pytest.mark.asyncio
async def test_a_step_ledger_effect_and_a_run_by_path_are_observed() -> None:
    case = _durable_case((RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),))
    observed = await _observed(case)
    observation = observed.observation
    assert observation['works']['r.s0']['view'] == {'class': 'completed'}
    assert observation['works']['r.s0']['attempts'] == [{'n': 1, 'end': 'completed'}]
    assert [(e['step_kind'], e['path']) for e in observation['ledger']['effects']] == [('queued', 'r.s0')]
    assert observation['read_defects'] == []
    _assert_judged(case, observation)


@pytest.mark.asyncio
async def test_an_outside_signal_is_sent_at_its_window_and_answered_in_the_model_words() -> None:
    wait = WaitFirst(members=(ArrivalMember(label='A', signal='GenNote', match_key=None),), until=3)
    event = Event(window=1, kind=SendSignal(path='r', signal='GenNote', payload='p0', match_key=None, dedup_key=None))
    case = _durable_case((wait,), events=(event,))
    observed = await _observed(case)
    assert [(e.index, e.window, e.outcome) for e in observed.driven.events] == [(0, 1, 'delivered')]
    _assert_judged(case, observed.observation)


@pytest.mark.asyncio
async def test_a_fault_is_armed_before_its_step_and_reported() -> None:
    step = RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue())
    case = _durable_case((step,), faults=(Fault(step_index=2, point='AFTER_END_COMMIT'),))
    observed = await _observed(case)
    report = observed.driven.faults[0]
    assert report.armed_at_step == 2
    assert report.fired_at_step is not None and report.fired_at_step >= 3
    assert not report.superseded


@pytest.mark.asyncio
@pytest.mark.parametrize('seed', [2, 20, 21, 24])
async def test_one_seed_gives_one_observation_when_no_two_siblings_race(seed: int) -> None:
    case = generate(seed)
    assert not _has_siblings(case), 'a case with siblings races: the order of their begins is the engine pick'
    first, second = await _observed(case), await _observed(case)
    assert observation_text(first.observation) == observation_text(second.observation)


@pytest.mark.asyncio
async def test_two_cases_use_one_database_and_the_second_finds_nothing_of_the_first() -> None:
    first = _durable_case((RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),))
    second = _durable_case((RunStep(kind='queued', work=_work('r.s1'), on_fail=OnFailContinue()),))
    await _observed(first)
    created = CASE_DATABASE.created
    observed = await _observed(second)
    assert CASE_DATABASE.created == created
    assert set(observed.observation['runs']) == {'r'}
    assert [e['path'] for e in observed.observation['ledger']['effects']] == ['r.s1']
    assert [s['path'] for s in observed.observation['ledger']['starts']] == ['r.s1']


@pytest.mark.asyncio
async def test_a_case_that_raised_gives_its_database_up(monkeypatch: pytest.MonkeyPatch) -> None:
    async def drive_that_raises(case: Case, pal: Palette, runtime: perennial.TestRuntime) -> driver.DriveResult:
        raise RuntimeError('planted')

    created = CASE_DATABASE.created
    with monkeypatch.context() as planted:
        planted.setattr(case_runner, 'drive', drive_that_raises)
        with pytest.raises(RuntimeError, match='planted'):
            await run_case(_durable_case(()))
    held = CASE_DATABASE.created
    await _observed(_durable_case(()))
    assert CASE_DATABASE.created == held + 1
    assert held - created <= 1


async def _clock_moves_of(case: Case, monkeypatch: pytest.MonkeyPatch) -> tuple[list[timedelta], int, CaseObserved]:
    """The advances of the test clock and the engine steps that a run of `case` really makes, and its observation."""
    advances: list[timedelta] = []
    stepped = 0
    advance, run_next = perennial.TestClock.advance, perennial.TestRuntime.run_next

    async def counted_advance(clock: perennial.TestClock, by: timedelta) -> object:
        advances.append(by)
        return await advance(clock, by)

    async def counted_step(runtime: perennial.TestRuntime) -> object:
        nonlocal stepped
        stepped += 1
        return await run_next(runtime)

    with monkeypatch.context() as counted:
        counted.setattr(perennial.TestClock, 'advance', counted_advance)
        counted.setattr(perennial.TestRuntime, 'run_next', counted_step)
        observed = await _observed(case)
    return advances, stepped, observed


@pytest.mark.asyncio
async def test_a_window_with_nothing_due_takes_two_advances_and_counts_every_step(monkeypatch: pytest.MonkeyPatch) -> None:
    case = _durable_case((RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),))
    advances, stepped, observed = await _clock_moves_of(case, monkeypatch)
    assert advances == [driver.SETTLE_STEP, 13 * driver.SETTLE_STEP]
    [window] = observed.driven.windows
    assert window.advances == 14
    assert observed.driven.steps == stepped + 12


@pytest.mark.asyncio
async def test_a_fault_that_is_due_in_a_step_with_nothing_due_keeps_its_step(monkeypatch: pytest.MonkeyPatch) -> None:
    body = (RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),)
    _, _, plain = await _clock_moves_of(_durable_case(body), monkeypatch)
    late = plain.driven.steps - 2
    advances, _, observed = await _clock_moves_of(_durable_case(body, faults=(Fault(late, 'AFTER_END_COMMIT'),)), monkeypatch)
    assert observed.driven.faults[0].armed_at_step == late
    assert observed.driven.steps == plain.driven.steps
    assert sum(advances, timedelta(0)) == 14 * driver.SETTLE_STEP


def _has_siblings(case: Case) -> bool:
    """True when a run of the case can have two things start at once: a graph, or a body that starts steps, children or sent runs."""
    runs = [run for run, _ in iter_runs(case.program)]
    return any(
        isinstance(run, Graph) or any(isinstance(stmt, (StartChild, StartStep, StartStepList, Send, StartRun)) for stmt in run.body) for run in runs
    )


def _assert_judged(case: Case, observation: JsonObject) -> None:
    report = judge(case, observation)
    assert report.passed, format_report(report)


def test_the_observation_of_a_case_text_does_not_depend_on_the_case_object_identity() -> None:
    case = generate(3)
    assert dataclasses.replace(case) == case


def test_a_real_time_inside_its_bound_has_no_overrun_and_one_past_it_gives_the_difference() -> None:
    bound = timedelta(seconds=30)
    assert driver.overrun_of(timedelta(seconds=30), bound) is None
    assert driver.overrun_of(timedelta(seconds=45), bound) == timedelta(seconds=15)


@pytest.mark.asyncio
async def test_a_run_to_idle_past_its_real_time_bound_is_a_grid_violation_and_gives_no_observation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(driver, 'RUN_TO_IDLE_REAL_MAXIMUM', timedelta(0))
    result = await run_case(_durable_case((RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),)))
    assert isinstance(result, CaseNotObserved), result
    assert isinstance(result.failure, driver.GridViolation)
    assert result.failure.cause == 'run_to_idle_too_slow'
    assert 'more than' in result.failure.detail


@pytest.mark.asyncio
async def test_a_window_past_its_real_time_bound_is_a_grid_violation_with_the_overrun(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(driver, 'WINDOW_REAL_MAXIMUM', timedelta(0))
    result = await run_case(_durable_case((RunStep(kind='queued', work=_work('r.s0'), on_fail=OnFailContinue()),)))
    assert isinstance(result, CaseNotObserved), result
    assert isinstance(result.failure, driver.GridViolation)
    assert result.failure.cause == 'window_too_slow'


@pytest.mark.asyncio
@pytest.mark.parametrize('window', [1, 2])
async def test_a_signal_whose_send_is_slow_still_arrives_before_a_wait_that_ends_in_its_window(
    window: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The wait opens in window 0 and ends in the window of the event: at its start plus the real seconds that passed before the
    wait opened. The send takes a minute of test time, far more than those seconds. The signal reaches the open wait, because
    the driver sends the event before the window starts; a send after the jump to the start would find the wait over and give
    `buffered`."""
    slow_send = timedelta(minutes=1)
    runtimes: list[perennial.TestRuntime] = []
    drive, send_event = driver.drive, driver.send_event

    async def drive_and_keep_the_runtime(case: Case, pal: Palette, runtime: perennial.TestRuntime) -> driver.DriveResult:
        runtimes.append(runtime)
        return await drive(case, pal, runtime)

    async def send_event_slowly(
        app: perennial.AsyncPerennial, pal: Palette, index: int, event: Event
    ) -> driver.EventReport | EngineFailure:
        advanced = await runtimes[-1].clock.advance(slow_send)
        assert isinstance(advanced, perennial.Ok), advanced
        return await send_event(app, pal, index, event)

    monkeypatch.setattr(case_runner, 'drive', drive_and_keep_the_runtime)
    monkeypatch.setattr(driver, 'send_event', send_event_slowly)
    wait = WaitFirst(members=(ArrivalMember(label='A', signal='GenAsk', match_key=None),), until=window)
    event = Event(window, SendSignal(path='r', signal='GenAsk', payload='p0', match_key=None, dedup_key=None))
    case = _durable_case((wait,), events=(event,))
    observed = await _observed(case)
    assert [(e.index, e.window, e.outcome) for e in observed.driven.events] == [(0, window, 'delivered')]
    _assert_judged(case, observed.observation)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('case', 'attempts', 'cancelled_child'),
    [
        pytest.param(second_step_of_a_child(), {'r.t1': 1, 'r.c.s0': 1, 'r.c.s1': 0}, 'r.c', id='second_step_of_a_child'),
        pytest.param(step_queued_after_a_retry(), {'r.a': 3, 'r.c.s1': 0}, 'r.c', id='step_queued_after_a_retry'),
        pytest.param(child_graph_started_after_a_retry(), {'r.q': 2, 'r.c.y': 1}, None, id='child_graph_started_after_a_retry'),
        pytest.param(
            child_graph_that_its_parent_cancels(), {'r.x': 1, 'r.c.a': 0, 'r.c.b': 0}, 'r.c', id='child_graph_that_its_parent_cancels'
        ),
    ],
)
async def test_the_engine_takes_the_work_of_a_window_by_its_due_time(
    case: Case, attempts: dict[str, int], cancelled_child: str | None
) -> None:
    """C2, R5: the order that the model gives to the work of one window is the order of the engine. The checker alone does not
    show it, because it lets a child that is cancelled in its last window end either way. A step that was never begun has no
    attempt."""
    observed = await _observed(case)
    _assert_judged(case, observed.observation)
    works, runs = observed.observation['works'], observed.observation['runs']
    assert {path: len(works[path]['attempts']) if path in works else 0 for path in attempts} == attempts
    if cancelled_child is not None:
        assert runs[cancelled_child]['end'] == {'end': 'CANCELLED', 'cause': 'parent_ended'}
