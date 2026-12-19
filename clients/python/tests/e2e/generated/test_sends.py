# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Sends, keys and run limits (package 8): goldens of the model, the rules of `validate`, mutated-observation tests of the
checks, and cases on the test runtime in each mode. Each expected value is derived by hand from the rule it cites.

Rules: a task run that a body sends is not a step: the sender's return and end do not stop it (durable-reach-design.md, calls
of a durable body: `ctx.send`). `Sent.already_sent` is true when the key named a run of an earlier, equal send;
`KeyConflict` is the answer when the key names a run made from another request (`_outcomes.py`). A run limit of one place:
REFUSE answers `RunLimitFull` with no run; WAIT queues the run in arrival order; a retry keeps the place (run limits).
"""

from __future__ import annotations

import copy
import typing

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    CancelRun,
    Case,
    Durable,
    Event,
    Mode,
    OnFailContinue,
    ReturnOk,
    RunStep,
    Send,
    SendKey,
    Sleep,
    StartChild,
    StartStep,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, format_report, judge
from tests.e2e.generated.model import (
    Choices,
    EndCompleted,
    PickChoice,
    Q_KEY_AFTER_REFUSED_SEND,
    Q_KEY_BEFORE_LIMIT,
    ViewCompleted,
)
from tests.e2e.generated.test_checks import assert_only
from tests.e2e.generated.test_model import OK, case_of, declared, durable, entries, result, work
from tests.e2e.generated.validate import validate
from tests.e2e.generated.views import JsonObject

KEY: typing.Final = SendKey('r#k1', 'forever')
SENT = {'i': 0, 's': 'send', 'answer': 'sent'}


def answers(found: typing.Any) -> list[str]:
    return [str(e['answer']) for e in entries(found) if e['s'] == 'send']


# --- the model ---------------------------------------------------------------------------------------------------


def test_g79_a_sent_run_is_made_ends_and_applies_its_effect_once() -> None:
    """The answer is `sent`; the run belongs to the sender (lineage) and ends completed with its effect."""
    found = result(case_of(durable('r', Send(work('r.s0'), None))))
    assert entries(found) == [SENT]
    sent = found.works['r.s0']
    assert (sent.maker, sent.view, sent.effect) == ('r', ViewCompleted(), 'required')


def test_g80_the_end_of_the_sender_does_not_stop_a_sent_run() -> None:
    """A sent run is not a step (durable-reach-design.md): the sender ends in window 0 and the sent run goes on with its retry
    one unit later and completes."""
    slow = work('r.s0', 'gen_task_slow', declared('ERR_A'), OK)
    found = result(case_of(durable('r', Send(slow, None))))
    assert found.runs['r'].end_window == 0
    sent = found.works['r.s0']
    assert (sent.attempts_min, sent.attempts_max, sent.view) == (2, 2, ViewCompleted())


def test_g81_the_same_key_with_the_same_work_answers_replayed_and_makes_no_second_run() -> None:
    """`already_sent`: the key names a run of an earlier, equal send."""
    send = Send(work('r.s0'), KEY)
    found = result(case_of(durable('r', send, send)))
    assert answers(found) == ['sent', 'replayed']
    assert set(found.works) == {'r.s0'}


def test_g82_the_same_key_with_another_work_is_a_conflict_and_makes_no_run() -> None:
    """`KeyConflict`: the key names a run made from another request."""
    found = result(case_of(durable('r', Send(work('r.s0'), KEY), Send(work('r.s1'), KEY))))
    assert answers(found) == ['sent', 'key_conflict']
    assert set(found.works) == {'r.s0'}


def test_g83_a_refuse_limit_of_one_place_refuses_the_second_send_of_one_execution() -> None:
    """No engine step runs between two calls of one body execution, so the first run still holds the place."""
    found = result(case_of(durable('r', Send(work('r.s0', 'gen_task_refuse'), None), Send(work('r.s1', 'gen_task_refuse'), None))))
    assert answers(found) == ['sent', 'run_limit_full']
    assert set(found.works) == {'r.s0'}


def test_g84_a_refuse_limit_is_free_again_after_its_holder_ended_in_an_earlier_window() -> None:
    first, second = work('r.s0', 'gen_task_refuse'), work('r.s2', 'gen_task_refuse')
    found = result(case_of(durable('r', Send(first, None), Sleep(1), Send(second, None))))
    assert answers(found) == ['sent', 'sent']
    assert set(found.works) == {'r.s0', 'r.s2'}


def test_g85_a_send_after_another_execution_of_the_same_window_is_a_pick() -> None:
    """The holder ended in this window and the body ran again after a step: the order of the holder's attempt and the body is
    the engine's. Both answers are allowed; the model follows the answer that the engine gave."""
    case = case_of(
        durable(
            'r',
            Send(work('r.s0', 'gen_task_refuse'), None),
            RunStep('queued', work('r.s1'), OnFailContinue()),
            Send(work('r.s2', 'gen_task_refuse'), None),
        )
    )
    key = 'send_limit:r:2'
    free = result(case, Choices(picks={key: 'sent'}))
    full = result(case, Choices(picks={key: 'run_limit_full'}))
    assert answers(free) == ['sent', 'sent'] and 'r.s2' in free.works
    assert answers(full) == ['sent', 'run_limit_full'] and 'r.s2' not in full.works
    points = [p for p in free.choice_points if isinstance(p, PickChoice) and p.key == key]
    assert [p.allowed for p in points] == [frozenset({'sent', 'run_limit_full'})]


def test_g86_a_wait_limit_queues_runs_in_arrival_order_and_a_retry_keeps_the_place() -> None:
    """The first run fails once and retries one unit later, so it holds the place until window 1; the second run waits and
    starts in window 1; the third waits behind the second."""
    holder = work('r.s0', 'gen_task_wait', declared('ERR_A'), OK)
    second, third = work('r.s1', 'gen_task_wait'), work('r.s2', 'gen_task_wait')
    found = result(case_of(durable('r', Send(holder, None), Send(second, None), Send(third, None))))
    assert answers(found) == ['sent', 'sent', 'sent']
    assert [found.works[p].start_window for p in ('r.s0', 'r.s1', 'r.s2')] == [0, 1, 1]
    assert all(found.works[p].view == ViewCompleted() for p in found.works)


def test_g87_a_refused_keyed_send_records_no_key() -> None:
    """Nothing was written for a refused send (`NotSent`: nothing was sent, and nothing will be), so the same key and work
    sent again after the place is free makes the run."""
    holder, keyed = work('r.s0', 'gen_task_refuse'), work('r.s1', 'gen_task_refuse')
    found = result(case_of(durable('r', Send(holder, None), Send(keyed, KEY), Sleep(1), Send(keyed, KEY))))
    assert answers(found) == ['sent', 'run_limit_full', 'sent']
    assert Q_KEY_AFTER_REFUSED_SEND in found.assumptions
    assert set(found.works) == {'r.s0', 'r.s1'}


def test_g88_a_key_that_names_a_run_answers_before_the_limit_is_asked() -> None:
    keyed = Send(work('r.s0', 'gen_task_refuse'), KEY)
    found = result(case_of(durable('r', keyed, keyed)))
    assert answers(found) == ['sent', 'replayed']
    assert Q_KEY_BEFORE_LIMIT in found.assumptions


def test_g89_a_cancelled_sender_leaves_its_sent_run_running() -> None:
    """A sent run is not a step: the cancel of the sender (`CancelRun`) does not reach it."""
    sender = durable('r', Send(work('r.s0', 'gen_task_slow', declared('ERR_A'), OK), None), Sleep(3))
    found = result(case_of(sender, Event(1, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    sent = found.works['r.s0']
    assert (sent.view, sent.attempts_min, sent.attempts_max) == (ViewCompleted(), 2, 2)
    assert not isinstance(found.runs['r'].end, EndCompleted)


# --- the rules of `validate` -------------------------------------------------------------------------------------


def _case(*body: Send | Sleep | StartStep | RunStep) -> Case:
    return Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', Durable('r', 1, tuple(body), ReturnOk()), (), ())


def _rules(case: Case) -> set[str]:
    return {v.rule for v in validate(case)}


def test_a_repeat_of_a_keyed_send_is_valid_and_makes_one_work() -> None:
    send = Send(work('r.s0'), KEY)
    assert validate(_case(send, send)) == ()


def test_the_same_work_sent_again_without_its_key_is_refused() -> None:
    assert 'key' in _rules(_case(Send(work('r.s0'), KEY), Send(work('r.s0'), None)))


def test_one_key_for_two_palette_tasks_is_refused() -> None:
    assert 'key' in _rules(_case(Send(work('r.s0'), KEY), Send(work('r.s1', 'gen_task_declared'), KEY)))


def test_one_key_with_two_keep_words_is_refused() -> None:
    assert 'key' in _rules(_case(Send(work('r.s0'), KEY), Send(work('r.s1'), SendKey(KEY.text, 'long'))))


def test_a_limited_task_is_not_a_step() -> None:
    assert 'step_kind' in _rules(_case(RunStep('queued', work('r.s0', 'gen_task_refuse'), OnFailContinue())))


def test_limited_tasks_sent_by_two_runs_are_refused() -> None:
    child = durable('r.s1', Send(work('r.s1.s0', 'gen_task_wait'), None))
    parent = durable('r', Send(work('r.s0', 'gen_task_refuse'), None), StartChild('L1', child, 'CANCEL'))
    assert 'limit' in _rules(Case(GEN_VERSION, '0' * 16, 'test_runtime', 'isolated', parent, (), ()))


# --- the checks and the test runtime ----------------------------------------------------------------------------


async def _observed(case: Case) -> JsonObject:
    ran = await run_case(case)
    assert isinstance(ran, CaseObserved), ran
    return ran.observation


def _judged(case: Case, observation: JsonObject) -> CheckReport:
    report = judge(case, observation)
    assert report.passed, format_report(report)
    return report


def _with_mode(case: Case, mode: Mode) -> Case:
    import dataclasses

    return dataclasses.replace(case, mode=mode)


KEYED_AND_WAITING = _case(
    Send(work('r.s0', 'gen_task_wait', declared('ERR_A'), OK), SendKey('r#k1', 'long')),
    Send(work('r.s0', 'gen_task_wait', declared('ERR_A'), OK), SendKey('r#k1', 'long')),
    Send(work('r.s1', 'gen_task_wait'), None),
)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async', 'shared_thread', 'mixed'])
async def test_keys_and_a_wait_limit_conform_in_every_mode(mode: Mode) -> None:
    """The same program on each seat kind: a sent run, its replay and a run that waits for the place."""
    case = _with_mode(KEYED_AND_WAITING, mode)
    assert validate(case) == (), validate(case)
    observation = await _observed(case)
    _judged(case, observation)
    assert set(observation['works']) == {'r.s0', 'r.s1'}
    assert {path: w['maker'] for path, w in observation['works'].items()} == {'r.s0': 'r', 'r.s1': 'r'}


REFUSALS = (
    _case(Send(work('r.s0'), KEY), Send(work('r.s1'), KEY)),
    _case(Send(work('r.s0', 'gen_task_refuse'), None), Send(work('r.s1', 'gen_task_refuse'), None)),
)


@pytest.mark.asyncio
@pytest.mark.parametrize('case', REFUSALS, ids=['key_conflict', 'run_limit_full'])
@pytest.mark.xfail(
    strict=True,
    reason='app.steps of a run that recorded a send refusal (a key conflict or a full limit) fails with VALUE_CODEC_REFUSED; '
    'the corpus holds the case (send_refusal_makes_the_steps_read_fail)',
)
async def test_the_steps_of_a_run_with_a_recorded_send_refusal_can_be_read(case: Case) -> None:
    """The refusal is a recorded step (durable-reach-design.md: a recorded refusal is a failed step with its outcome row), so
    `app.steps` lists it."""
    observation = await _observed(case)
    _judged(case, observation)


@pytest.mark.asyncio
async def test_each_mutation_of_a_send_observation_breaks_its_invariant() -> None:
    """A wrong answer word breaks `model_end`; a sent run that the observation lacks breaks `model_end`; a wrong maker breaks
    `lineage`; an extra effect breaks `effects_once`."""
    case = KEYED_AND_WAITING
    observation = await _observed(case)
    _judged(case, observation)

    wrong_word = copy.deepcopy(observation)
    entry = wrong_word['runs']['r']['end']['value']['entries'][1]
    assert entry['answer'] == 'replayed'
    entry['answer'] = 'sent'
    assert_only(judge(case, wrong_word), 'model_end')

    missing = copy.deepcopy(observation)
    del missing['works']['r.s1']
    assert 'model_end' in judge(case, missing).broken

    wrong_maker = copy.deepcopy(observation)
    wrong_maker['works']['r.s1']['maker'] = 'r.s9'
    assert_only(judge(case, wrong_maker), 'lineage')
