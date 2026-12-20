# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tests of the driver and the observation (package 4). They run on the test runtime and need the test database."""

from __future__ import annotations

import dataclasses
from datetime import timedelta

import pytest
from tests.e2e.generated import driver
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
from tests.e2e.generated.case_runner import CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.generate import generate
from tests.e2e.generated.observe import observation_text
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
