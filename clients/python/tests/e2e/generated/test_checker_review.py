# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The checker accepts no more than the model says (review findings K1 to K7): each test changes one fact of a real
observation that the older checker accepted, and the invariant that must catch it breaks."""

from __future__ import annotations

import copy
import dataclasses

import pytest
from tests.e2e.generated.case import (
    ArrivalMember,
    Case,
    Durable,
    OnFailContinue,
    Record,
    ReturnErr,
    ReturnOk,
    RunStep,
    ScriptOk,
    WaitFirst,
    Work,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import (
    _loosen,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    crash_traceable,
    format_report,
    judge,
    model_end,
)
from tests.e2e.generated.choices import choices_of
from tests.e2e.generated.model import Expectation, expect  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from tests.e2e.generated.test_checks import load, load_live
from tests.e2e.generated.test_model import case_of, signal
from tests.e2e.generated.views import JsonObject


def test_k1_a_task_run_that_the_model_made_and_that_a_fault_hit_is_not_allowed_to_be_missing() -> None:
    """Seed 41: the step `r.s3.m1` lost its attempt (the fault `AFTER_BEGIN_COMMIT` took it); the task run exists with at least one attempt.
    The expectation is the one of the whole observation; the task run is then missing from the read."""
    case, observation = load(41)
    expectation = expect(case, choices_of(case, observation))
    assert isinstance(expectation, Expectation)
    work = expectation.works['r.s3.m1']
    assert work.attempts_min > 0 and not work.may_not_exist
    del observation['works']['r.s3.m1']
    found = model_end(expectation, observation)
    assert any(f.subject == 'r.s3.m1' and f.observed == 'no such task run' for f in found), found


def test_k2_an_extra_body_start_needs_its_own_fired_fault_and_a_start_on_another_path_does_not_share_it() -> None:
    """Design 3.5: one fired `BEFORE_END_COMMIT` allows one extra body start in the whole case. Seed 7 has no such fault
    fired: one extra start on one path breaks `bodies_bounded`; with the fault fired, a second extra start on another path does."""
    case, observation = load(7)
    start = next(s for s in observation['ledger']['starts'] if s['path'] == 'r.s1')
    observation['ledger']['starts'].append(dict(start))
    assert 'bodies_bounded' in judge(case, observation).broken
    fault = observation['faults'][0]
    fault['point'], fault['armed_at_step'], fault['fired_at_step'], fault['superseded'] = 'BEFORE_END_COMMIT', 0, 1, False
    assert 'bodies_bounded' not in judge(case, observation).broken
    other = next(s for s in observation['ledger']['starts'] if s['path'] not in ('r.s1',) and not s['path'].endswith('.s0'))
    observation['ledger']['starts'].append(dict(other))
    assert 'bodies_bounded' in judge(case, observation).broken


@pytest.mark.asyncio
async def test_k2_a_database_start_needs_a_fired_database_step_fault() -> None:
    """The allowance of `BEFORE_END_COMMIT` is for queued and inline steps; an extra start of a database step needs
    `BEFORE_DATABASE_STEP_COMMIT`."""
    work = Work('r.s0', 'gen_db_step', (ScriptOk(),))
    case = case_of(Durable('r', 1, (RunStep('database', work, OnFailContinue()),), ReturnOk()))
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    observation: JsonObject = ran.observation
    assert 'bodies_bounded' not in judge(case, observation).broken  # the known state-read finding of database steps may stand
    observation['ledger']['starts'].append(dict(next(s for s in observation['ledger']['starts'] if s['path'] == 'r.s0')))
    fault = {'point': 'BEFORE_END_COMMIT', 'step_index': 0, 'armed_at_step': 0, 'fired_at_step': 1, 'superseded': False}
    observation['faults'] = [fault]
    assert 'bodies_bounded' in judge(case, observation).broken
    fault['point'] = 'BEFORE_DATABASE_STEP_COMMIT'
    assert 'bodies_bounded' not in judge(case, observation).broken


def test_k3_an_effect_whose_only_attempt_was_lost_before_its_body_needs_a_fault_that_loses_after_the_body() -> None:
    """Seed 41: the fault `AFTER_BEGIN_COMMIT` took the only attempt of `r.s3.m1` before its body ran, so no effect may stand
    for it (design 3.5)."""
    case, observation = load(41)
    assert not any(e['path'] == 'r.s3.m1' for e in observation['ledger']['effects'])
    observation['ledger']['effects'].append({'step_kind': 'queued', 'path': 'r.s3.m1', 'operation': 1})
    report = judge(case, observation)
    assert 'history_matches_effects' in report.broken, format_report(report)


def test_k4_a_returned_outcome_with_another_cause_code_is_not_the_same_view() -> None:
    returned = {'class': 'outcome_returned', 'cause': {'class': 'system_failure', 'code': 'ATTEMPT_LOST_WITH_WORKER'}}
    other = {'class': 'outcome_returned', 'cause': {'class': 'system_failure', 'code': 'SIGNAL_WAIT_TIMED_OUT'}}
    assert _loosen(returned) != _loosen(other)
    nested = {'class': 'outcome_returned', 'cause': {'class': 'outcome_returned', 'cause': {'class': 'declared_error', 'code': 'ERR_A'}}}
    seen = {'class': 'outcome_returned', 'cause': {'class': 'unmodelled', 'text': 'the code returned the failed outcome NotCompleted (FAILED_OUTCOME_RETURNED) of the call'}}
    assert _loosen(nested) == _loosen(seen)
    declared = {'class': 'outcome_returned', 'cause': {'class': 'declared_error', 'code': 'ERR_A'}}
    assert _loosen(declared) == _loosen({'class': 'outcome_returned', 'cause': {'class': 'declared_error', 'code': 'GEN_ERROR'}})


@pytest.mark.asyncio
async def test_k5_a_wrong_recorded_text_breaks_the_check_when_the_run_ended_in_error() -> None:
    """DUR-16: the record gives the text of its statement; the end of the run does not change that."""
    case = case_of(Durable('r', 1, (Record('t'),), ReturnErr('ERR_A')))
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    observation: JsonObject = ran.observation
    assert judge(case, observation).passed, format_report(judge(case, observation))
    wrong = copy.deepcopy(observation)
    next(e for e in wrong['reads'] if e['kind'] == 'record')['record'] = 'other'
    report = judge(case, wrong)
    assert report.broken == ('replay_stable_reads',), format_report(report)


@pytest.mark.asyncio
async def test_k6_two_signals_that_one_consumer_took_are_not_two_consumers() -> None:
    """Two waits each take one `GenNote`; the history names the wait by its journal step. One step for both breaks `signals_once`."""
    program = Durable(
        'r',
        1,
        (
            WaitFirst((ArrivalMember('L1', 'GenNote', 'a'),), 3),
            WaitFirst((ArrivalMember('L2', 'GenNote', 'b'),), 3),
        ),
        ReturnOk(),
    )
    case: Case = case_of(program, signal(1, 'r', 'GenNote', 'p0', key='a'), signal(1, 'r', 'GenNote', 'p1', key='b'))
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    observation: JsonObject = ran.observation
    assert judge(case, observation).passed, format_report(judge(case, observation))
    wrong = copy.deepcopy(observation)
    consumed = [e for e in wrong['runs']['r']['history'] if e['event'] == 'SignalConsumed']
    assert len(consumed) == 2 and consumed[0]['step'] != consumed[1]['step']
    consumed[1]['step'] = consumed[0]['step']
    report = judge(case, wrong)
    assert 'signals_once' in report.broken, format_report(report)


def test_k7_a_live_shared_child_death_gives_the_shared_code_and_a_test_runtime_case_does_not() -> None:
    """R10: the occupants of a dead shared child end `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`; only a live case of a mode with
    shared children has them, and only when a child-death fault fired."""
    case, _ = load_live(86)
    fault = {'point': 'CHILD_PROCESS_DIES_IN_BODY', 'step_index': 0, 'armed_at_step': 0, 'fired_at_step': None, 'superseded': False}
    lost = {'n': 1, 'end': 'ended_by_engine', 'code': 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS'}
    observation: JsonObject = {'faults': [fault], 'works': {'r.s0': {'attempts': [lost]}, 'r.s1': {'attempts': [dict(lost)]}}}
    live = dataclasses.replace(case, mode='shared_async', runtime='live')
    assert crash_traceable(live, observation) == []
    assert crash_traceable(dataclasses.replace(live, mode='isolated'), observation) != []
    assert crash_traceable(dataclasses.replace(live, runtime='test_runtime'), observation) != []
    observation['faults'] = []
    assert crash_traceable(live, observation) != []


def test_m7_the_two_refusals_of_a_signal_to_a_run_that_is_ending_or_ended_are_two_words() -> None:
    """R14: `SignalRefusedWorkflowRunEnding` and `RunAlreadyEnded` are separate refusals; the driver gives them separate words."""
    import perennial
    from datetime import UTC, datetime

    from tests.e2e.generated.driver import _delivery_of  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

    subject = perennial.ReasonSubject(call=perennial.CallName.SIGNAL, target=None)
    ending = perennial.NotSignaled(reason=perennial.SignalRefusedWorkflowRunEnding(subject=subject, detail='ending'))
    ended = perennial.NotSignaled(reason=perennial.RunAlreadyEnded(end=next(iter(perennial.RunEndKind)), ended_at=datetime.now(UTC), subject=subject, detail='ended'))
    assert _delivery_of(ending) == 'run_ending'
    assert _delivery_of(ended) == 'run_ended'


@pytest.mark.asyncio
async def test_m8_a_run_that_raised_is_quarantined_with_its_reason_and_a_run_that_did_not_is_never_quarantined() -> None:
    """D34, R40: the history of a raising run holds one `WorkflowRunQuarantined` with `WORKFLOW_CODE_RAISED`."""
    from tests.e2e.generated.case import BodyRaises, CancelRun, Event, Sleep

    case = case_of(Durable('r', 1, (Sleep(1),), BodyRaises()), Event(2, CancelRun('r', 'LET_RUNNING_STEPS_FINISH')))
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    observation: JsonObject = ran.observation
    assert judge(case, observation).passed, format_report(judge(case, observation))

    missing = copy.deepcopy(observation)
    missing['runs']['r']['history'] = [e for e in missing['runs']['r']['history'] if e['event'] != 'WorkflowRunQuarantined']
    assert judge(case, missing).broken == ('history_consistent',)

    other_reason = copy.deepcopy(observation)
    next(e for e in other_reason['runs']['r']['history'] if e['event'] == 'WorkflowRunQuarantined')['reason'] = 'OTHER'
    assert judge(case, other_reason).broken == ('history_consistent',)

    plain = case_of(Durable('r', 1, (Sleep(1),), ReturnOk()))
    ran_plain = await run_case(plain)
    assert isinstance(ran_plain, CaseObserved), ran_plain
    invented = copy.deepcopy(ran_plain.observation)
    invented['runs']['r']['history'].append({'event': 'WorkflowRunQuarantined', 'reason': 'WORKFLOW_CODE_RAISED'})
    assert 'history_consistent' in judge(plain, invented).broken


def test_m9_a_pick_that_the_model_defaulted_is_a_finding_when_the_observation_holds_its_subject() -> None:
    """Design 2.3: the model never guesses the engine's choice. The stop of a step in the window of its end is a pick; with no
    answer read, the model takes the first option. A step that the observation holds must have shown its end."""
    from tests.e2e.generated.case import StartStep, StopSteps
    from tests.e2e.generated.checks import choice_allowed
    from tests.e2e.generated.test_model import durable, result, work

    case = case_of(durable('r', StartStep('L1', work('r.s0')), StopSteps(('L1',))))
    expectation = result(case)
    held: JsonObject = {'runs': {'r': {}}, 'works': {'r.s0': {}}}
    found = choice_allowed(None, expectation, held)
    assert [f.subject for f in found] == ['cancel_race:r.s0']
    absent: JsonObject = {'runs': {'r': {}}, 'works': {}}
    assert choice_allowed(None, expectation, absent) == []
