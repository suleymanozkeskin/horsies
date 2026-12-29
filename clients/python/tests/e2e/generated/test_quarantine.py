# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A body that raises blocks its run (package 8): goldens of the model, the rules of `validate`, and cases on the test runtime
in each mode. Each expected value is derived by hand from the promise it cites.

Promises: D34 (an exception that escapes the function blocks the run `BLOCKED(UNHANDLED_EXCEPTION)`; no automatic retry),
R33 (a blocked run can be cancelled), R40 (a blocked run never continues on a guess and never fails on its own), R49 (a blocked
child keeps its parent waiting: the reason that only the root may raise in a generated case).
"""

from __future__ import annotations

import dataclasses

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    BodyRaises,
    CancelRun,
    Case,
    Durable,
    Event,
    Fault,
    Mode,
    OnFailContinue,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    SendSignal,
    Sleep,
    StartChild,
    StartStep,
    Work,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, format_report, judge
from tests.e2e.generated.model import end_json
from tests.e2e.generated.test_model import durable, result
from tests.e2e.generated.validate import closing_window, validate
from tests.e2e.generated.views import JsonObject


def blocked_root(*body: object, closing: int | None = None, events: tuple[Event, ...] = ()) -> Case:
    root = Durable('r', 1, tuple(body), BodyRaises())  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    window = closing_window(root) if closing is None else closing
    cancel = Event(window, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))
    return Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', root, (*events, cancel), ())


# --- the model ---------------------------------------------------------------------------------------------------


def test_g90_a_blocked_root_has_no_end_until_the_cancel_and_ends_cancelled_by_the_operator() -> None:
    """D34, R33: the root blocks after its body; the cancel closes it in its window."""
    case = blocked_root(Sleep(1))
    assert validate(case) == (), validate(case)
    found = result(case)
    assert end_json(found.runs['r'].end) == {'end': 'CANCELLED', 'cause': 'operator'}
    assert found.runs['r'].end_window == closing_window(case.program) == 2
    assert found.open_runs == frozenset()


def test_g91_a_blocked_root_keeps_its_cancel_child_until_the_cancel_closes_it() -> None:
    """A quarantined run keeps its open steps and children; only a later cancel
    ends them by its policy."""
    child = durable('r.s0', Sleep(3))
    case = blocked_root(StartChild('L1', child, 'CANCEL'))
    found = result(case)
    assert end_json(found.runs['r.s0'].end) == {'end': 'CANCELLED', 'cause': 'parent_ended'}
    assert found.runs['r.s0'].end_window == 1
    assert found.assumptions == frozenset()


def test_g92_a_kept_child_goes_on_while_the_root_is_blocked() -> None:
    """R32: a `KEEP_RUNNING` child is not reached by the cancel; it completes in window 2, the cancel comes in window 3."""
    child = durable('r.s0', Sleep(2))
    case = blocked_root(StartChild('L1', child, 'KEEP_RUNNING'))
    assert closing_window(case.program) == 3
    found = result(case)
    assert end_json(found.runs['r.s0'].end)['end'] == 'COMPLETED'
    assert found.runs['r.s0'].end_window == 2


# --- the rules of `validate` -------------------------------------------------------------------------------------


def _rules(case: Case) -> set[str]:
    return {v.rule for v in validate(case)}


def test_a_raise_of_a_child_run_is_refused() -> None:
    child = Durable('r.s0', 1, (), BodyRaises())
    plain = Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', durable('r', StartChild('L1', child, 'CANCEL')), (), ())
    assert 'quarantine' in _rules(plain)


def test_a_blocked_root_without_its_closing_cancel_is_refused() -> None:
    root = Durable('r', 1, (Sleep(1),), BodyRaises())
    assert 'quarantine' in _rules(Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', root, (), ()))


def test_a_closing_cancel_before_the_body_can_have_raised_is_refused() -> None:
    assert 'quarantine' in _rules(blocked_root(Sleep(2), closing=2))
    assert validate(blocked_root(Sleep(2), closing=3)) == ()


def test_a_signal_to_a_blocked_root_is_refused() -> None:
    signal = Event(0, SendSignal('r', 'GenNote', 'p', None, None))
    assert 'quarantine' in _rules(blocked_root(Sleep(1), events=(signal,)))


# --- the test runtime --------------------------------------------------------------------------------------------


async def _observed(case: Case) -> JsonObject:
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    return ran.observation


def _judged(case: Case, observation: JsonObject) -> CheckReport:
    report = judge(case, observation)
    assert report.passed, format_report(report)
    return report


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async', 'shared_thread', 'mixed'])
async def test_a_blocked_root_is_closed_by_the_cancel_in_every_mode(mode: Mode) -> None:
    """The root raises after its sleep; the engine blocks it; the cancel in window 2 ends it cancelled by the operator."""
    case = dataclasses.replace(blocked_root(Sleep(1)), mode=mode)
    observation = await _observed(case)
    _judged(case, observation)
    assert observation['runs']['r']['end'] == {'end': 'CANCELLED', 'cause': 'operator'}
    assert [e['event'] for e in observation['runs']['r']['history'] if e['event'] == 'WorkflowRunQuarantined'] == ['WorkflowRunQuarantined']


@pytest.mark.asyncio
async def test_an_unwaited_step_of_a_blocked_root_is_cancelled_and_a_kept_child_goes_on() -> None:
    """The step (a retry one unit later) is still open when the body raises in window 0; the kept child sleeps 3 units. The
    engine ends the step cancelled by the parent and lets the kept child complete; the cancel closes the root in window 4."""
    step = Work('r.s0', 'gen_task_slow', (ScriptDeclaredError('ERR_A'), ScriptOk()))
    case = blocked_root(StartStep('L1', step), StartChild('L2', durable('r.s1', Sleep(3)), 'KEEP_RUNNING'))
    observation = await _observed(case)
    _judged(case, observation)
    assert observation['works']['r.s0']['view'] == {'class': 'cancelled', 'cause': 'parent_ended'}
    assert observation['runs']['r.s1']['end']['end'] == 'COMPLETED'


@pytest.mark.asyncio
async def test_a_retry_that_becomes_due_while_the_root_is_blocked_does_not_begin() -> None:
    """D34p: an open step keeps its state. `r.s0` fails its first attempt in window 0, before the second waited step is queued.
    Its retry is due in window 1, when the root is blocked. The cancel of window 2 ends the step after one attempt."""
    step = Work('r.s0', 'gen_task_slow', (ScriptDeclaredError('ERR_A'), ScriptOk()))
    waited = [RunStep('queued', Work(path, 'gen_task_none', (ScriptOk(),)), OnFailContinue()) for path in ('r.s1', 'r.s2')]
    case = blocked_root(StartStep('L1', step), *waited, closing=2)
    observation = await _observed(case)
    _judged(case, observation)
    assert [attempt['n'] for attempt in observation['works']['r.s0']['attempts']] == [1]
    assert observation['works']['r.s0']['view'] == {'class': 'cancelled', 'cause': 'parent_ended'}


@pytest.mark.asyncio
async def test_the_crash_point_after_the_quarantine_commit_fires_and_the_run_stays_blocked() -> None:
    """`AFTER_QUARANTINE_COMMIT` is reached only by a quarantine (design 3.4)."""
    case = dataclasses.replace(blocked_root(Sleep(1)), faults=(Fault(step_index=0, point='AFTER_QUARANTINE_COMMIT'),))
    observation = await _observed(case)
    _judged(case, observation)
    fault = observation['faults'][0]
    assert fault['fired_at_step'] is not None, fault
