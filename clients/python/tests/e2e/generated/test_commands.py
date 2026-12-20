# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Outside commands (package 7, part 2): an outside cancel, on the test runtime and through the checks. The expected values
are the ones of the goldens `g71` to `g76` in `test_model_signals.py`, derived there from R31, R32 and R48."""

from __future__ import annotations

import copy

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    CancelRun,
    Case,
    Durable,
    Event,
    OnFailContinue,
    ReturnOk,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    Sleep,
    StartChild,
    Work,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.test_checks import assert_only
from tests.e2e.generated.views import JsonObject


def _case(body: tuple[object, ...], *events: Event, mode: str = 'shared_async') -> Case:
    program = Durable('r', 1, body, ReturnOk())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    return Case(GEN_VERSION, '00000000000000fd', 'test_runtime', mode, program, events, ())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def _cancel(window: int, path: str, steps: str = 'STOP_RUNNING_STEPS') -> Event:
    return Event(window, CancelRun(path, steps))  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


async def _observed(case: Case) -> JsonObject:
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    return ran.observation


@pytest.mark.asyncio
@pytest.mark.parametrize('steps', ['LET_RUNNING_STEPS_FINISH', 'STOP_RUNNING_STEPS'])
async def test_a_cancel_of_the_root_ends_it_and_its_cancel_child_and_keeps_the_keep_running_child(steps: str) -> None:
    first = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    second = Durable('r.s1', 1, (Sleep(3),), ReturnOk())
    case = _case((StartChild('L0', first, 'CANCEL'), StartChild('L1', second, 'KEEP_RUNNING'), Sleep(4)), _cancel(1, 'r', steps))
    observation = await _observed(case)
    report = judge(case, observation)
    assert report.passed, format_report(report)
    assert observation['runs']['r']['end'] == {'end': 'CANCELLED', 'cause': 'operator'}
    assert observation['runs']['r.s0']['end'] == {'end': 'CANCELLED', 'cause': 'parent_ended'}
    assert observation['runs']['r.s1']['end']['end'] == 'COMPLETED'
    assert observation['events'][0]['outcome'] == 'applied'

    wrong_word = copy.deepcopy(observation)
    wrong_word['events'][0]['outcome'] = 'run_already_ended'
    assert_only(judge(case, wrong_word), 'signals_once')

    wrong_cause = copy.deepcopy(observation)
    wrong_cause['runs']['r']['end'] = {'end': 'CANCELLED', 'cause': 'parent_ended'}
    assert 'model_end' in judge(case, wrong_cause).broken


@pytest.mark.asyncio
async def test_a_parent_reads_the_child_that_the_operator_cancelled() -> None:
    child = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    case = _case((RunChild(child, OnFailContinue()),), _cancel(1, 'r.s0'))
    observation = await _observed(case)
    report = judge(case, observation)
    assert report.passed, format_report(report)
    assert observation['runs']['r.s0']['end'] == {'end': 'CANCELLED', 'cause': 'operator'}
    entry = observation['runs']['r']['end']['value']['entries'][0]
    assert entry == {'i': 0, 's': 'run_child', 'view': {'class': 'cancelled', 'cause': 'operator'}}


@pytest.mark.asyncio
async def test_a_cancel_before_a_due_retry_stops_the_attempt_that_never_ran() -> None:
    step = RunStep('queued', Work('r.s0', 'gen_task_slow', (ScriptDeclaredError('ERR_A'), ScriptOk())), OnFailContinue())
    case = _case((step,), _cancel(1, 'r'))
    observation = await _observed(case)
    report = judge(case, observation)
    assert report.passed, format_report(report)
    assert [a['n'] for a in observation['works']['r.s0']['attempts']] == [1]


@pytest.mark.asyncio
async def test_a_second_cancel_and_a_cancel_after_completion_get_their_typed_refusals() -> None:
    twice = _case((Sleep(3),), _cancel(1, 'r'), _cancel(2, 'r'))
    observation = await _observed(twice)
    report = judge(twice, observation)
    assert report.passed, format_report(report)
    assert [e['outcome'] for e in observation['events']] == ['applied', 'run_already_ended']
    late = _case((), _cancel(1, 'r'))
    observation = await _observed(late)
    report = judge(late, observation)
    assert report.passed, format_report(report)
    assert [e['outcome'] for e in observation['events']] == ['run_already_ended']
