# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The keyed start of the root, a lost reply of that start, and a repeat of it (package 8d).

Promises (`_outcomes.py`): `Started.already_started` is true when the key named a run of an earlier, equal start;
`KeyConflict` is the answer when the key names a run made from another request. `TestRuntime.lose_next_reply` commits the next
call and loses its reply once; the library repeats the call inside the call, so the caller sees the committed answer. No promise
says whether `already_started` is then true: the model takes the engine's word as a pick (`Q-LOST-START-REPLY-ANSWER`).
"""

from __future__ import annotations

import copy
import dataclasses

import pytest
from tests.e2e.generated.case import (
    CancelRun,
    Case,
    Event,
    Fault,
    KeyedStart,
    Mode,
    PlainStart,
    RepeatStart,
    canonical_json,
    parse_case,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.checks import format_report, judge
from tests.e2e.generated.choices import choices_of
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.live_filter import LivePlan, NotLive, plan_live
from tests.e2e.generated.model import ChoiceRefused, Choices, PickChoice, expect
from tests.e2e.generated.moves import candidates, case_size
from tests.e2e.generated.test_checks import assert_only
from tests.e2e.generated.test_model import case_of, durable, result, work
from tests.e2e.generated.validate import validate
from tests.e2e.generated.case import RunStep, OnFailContinue

STEP = RunStep('queued', work('r.s0'), OnFailContinue())


def keyed(start: KeyedStart, *events: Event, mode: Mode = 'isolated') -> Case:
    base = case_of(durable('r', STEP))
    case = dataclasses.replace(base, root_start=start, events=tuple(events), mode=mode)
    assert validate(case) == (), validate(case)
    return case


def test_a_plain_start_answers_started() -> None:
    found = result(case_of(durable('r', STEP)))
    assert found.start_answer == 'started'
    assert not [p for p in found.choice_points if isinstance(p, PickChoice) and p.key.startswith('start_answer:')]


def test_a_keyed_start_with_no_lost_reply_answers_started() -> None:
    found = result(keyed(KeyedStart(False)))
    assert found.start_answer == 'started'
    assert found.assumptions == frozenset()


@pytest.mark.parametrize('same_input,word', [(True, 'replayed'), (False, 'key_conflict')])
def test_a_repeat_of_the_keyed_start_is_replayed_with_the_same_input_and_a_key_conflict_with_another(same_input: bool, word: str) -> None:
    found = result(keyed(KeyedStart(False), Event(1, RepeatStart('r', same_input))))
    assert [(fact.event_index, fact.outcome) for fact in found.signals['r']] == [(0, word)]


def test_a_repeat_after_the_run_ended_is_still_answered_by_the_key() -> None:
    found = result(keyed(KeyedStart(False), Event(3, RepeatStart('r', True))))
    assert found.runs['r'].end_window < 3
    assert found.signals['r'][0].outcome == 'replayed'


def test_a_lost_reply_answers_started_with_already_started_false() -> None:
    """A repaired lost-reply start returns Started with already_started false; the engine
    answers true today (core item 62). The model has no pick here."""
    case = keyed(KeyedStart(True))
    found = result(case, Choices(picks={'start_answer:r': 'replayed'}))
    assert found.start_answer == 'started'
    assert found.assumptions == frozenset()
    assert not [p for p in found.choice_points if isinstance(p, PickChoice) and p.key == 'start_answer:r']


def test_a_pick_outside_the_answers_of_a_crash_and_a_lost_reply_is_refused() -> None:
    case = dataclasses.replace(keyed(KeyedStart(True)), faults=(Fault(0, 'AFTER_SEND_COMMIT'),))
    refused = expect(case, Choices(picks={'start_answer:r': 'replayed'}))
    assert isinstance(refused, ChoiceRefused)


def test_a_repeat_of_the_start_needs_a_keyed_start_of_the_root() -> None:
    plain = dataclasses.replace(case_of(durable('r', STEP)), events=(Event(1, RepeatStart('r', True)),))
    assert [v.subject for v in validate(plain)] == ['event0']


def test_a_repeat_names_the_root() -> None:
    other = dataclasses.replace(keyed(KeyedStart(False)), events=(Event(1, RepeatStart('r.s0', True)),))
    assert [v.subject for v in validate(other)] == ['event0']


def test_a_repeat_may_not_share_the_window_of_a_cancel() -> None:
    case = dataclasses.replace(
        keyed(KeyedStart(False)), events=(Event(1, CancelRun('r', 'LET_RUNNING_STEPS_FINISH')), Event(1, RepeatStart('r', True)))
    )
    assert [v.subject for v in validate(case)] == ['event0', 'event1']


def test_the_case_text_keeps_the_start_and_the_repeat() -> None:
    case = keyed(KeyedStart(True), Event(2, RepeatStart('r', False)))
    assert parse_case(canonical_json(case)) == case
    text = listing(case)
    assert 'root start: keyed, the reply of the first call is lost once' in text
    assert 'start r again with its key and another input' in text


def test_a_lost_reply_of_the_start_is_not_live_and_a_kept_one_is() -> None:
    lost = plan_live(dataclasses.replace(keyed(KeyedStart(True)), runtime='live'))
    assert isinstance(lost, NotLive) and lost.reason == 'lost_start_reply'
    kept = plan_live(dataclasses.replace(keyed(KeyedStart(False), Event(1, RepeatStart('r', False))), runtime='live'))
    assert isinstance(kept, LivePlan), kept


def test_the_shrinker_loses_the_lost_reply_then_the_key_but_keeps_the_key_while_a_repeat_stands() -> None:
    lost = keyed(KeyedStart(True), Event(1, RepeatStart('r', False)))
    smaller = [c for c in candidates(lost)]
    assert all(case_size(c) < case_size(lost) for c in smaller)
    assert any(c.root_start == KeyedStart(False) for c in smaller)
    assert any(c.events == (Event(1, RepeatStart('r', True)),) for c in smaller)
    assert not any(c.root_start == PlainStart() for c in smaller if c.events)
    assert any(c.root_start == PlainStart() for c in candidates(keyed(KeyedStart(False))))


def test_generated_cases_cover_the_plain_the_keyed_and_the_lost_start_and_repeats_of_both_kinds() -> None:
    cases = [generate(seed) for seed in range(1, 201)]
    starts = {c.root_start for c in cases}
    assert starts == {PlainStart(), KeyedStart(False), KeyedStart(True)}
    repeats = {e.kind.same_input for c in cases for e in c.events if isinstance(e.kind, RepeatStart)}
    assert repeats == {True, False}
    assert all(not isinstance(e.kind, RepeatStart) for c in cases if isinstance(c.root_start, PlainStart) for e in c.events)


# --- the checker on a real observation --------------------------------------------------------------------------------


async def observed(case: Case) -> CaseObserved:
    found = await run_case(case)
    assert isinstance(found, CaseObserved), found
    return found


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['isolated', 'shared_async'])
async def test_a_keyed_start_repeated_with_both_inputs_passes_every_invariant(mode: Mode) -> None:
    case = keyed(KeyedStart(False), Event(0, RepeatStart('r', True)), Event(1, RepeatStart('r', False)), mode=mode)
    seen = await observed(case)
    assert seen.driven.started_how == 'started'
    assert [e.outcome for e in seen.driven.events] == ['replayed', 'key_conflict']
    report = judge(case, seen.observation)
    assert report.passed, format_report(report)


@pytest.mark.asyncio
async def test_a_lost_reply_of_the_start_is_judged_against_the_decided_started_answer() -> None:
    case = keyed(KeyedStart(True), Event(1, RepeatStart('r', True)))
    seen = await observed(case)
    # The in-call repair answers what the first try caused: the start of the root run, not a replay of it.
    assert seen.driven.started_how == 'started'
    assert [e.outcome for e in seen.driven.events] == ['replayed']
    report = judge(case, seen.observation)
    assert report.passed, format_report(report)


@pytest.mark.asyncio
async def test_the_checker_refuses_a_start_answer_that_the_model_does_not_allow() -> None:
    case = keyed(KeyedStart(False))
    seen = await observed(case)
    for word in ('replayed', 'maybe_started'):
        wrong = copy.deepcopy(seen.observation)
        wrong['drive']['started_how'] = word  # type: ignore[index]  # SAFETY: the observation is a JSON object whose shape this test knows; its type does not declare the shape
        report = judge(case, wrong)
        assert report.broken == ('signals_once',), format_report(report)
        first = report.first
        assert first is not None and first.subject == 'the answer of the root start', format_report(report)


@pytest.mark.asyncio
async def test_the_checker_names_a_repeat_that_got_the_wrong_word_or_a_crash_answer_that_no_fault_explains() -> None:
    case = keyed(KeyedStart(False), Event(1, RepeatStart('r', True)))
    seen = await observed(case)
    for word in ('key_conflict', 'maybe_started'):
        wrong = copy.deepcopy(seen.observation)
        wrong['events'][0]['outcome'] = word  # type: ignore[index]  # SAFETY: the observation is a JSON object whose shape this test knows; its type does not declare the shape
        assert_only(judge(case, wrong), 'signals_once')


# --- a crash at the commit of a call that creates runs -----------------------------------------------------------------

CRASH = Fault(0, 'AFTER_SEND_COMMIT')


def test_a_crash_armed_before_the_first_call_gives_maybe_started() -> None:
    assert result(dataclasses.replace(keyed(KeyedStart(False)), faults=(CRASH,))).start_answer == 'maybe_started'
    assert result(dataclasses.replace(case_of(durable('r', STEP)), faults=(CRASH,))).start_answer == 'maybe_started'


def test_a_crash_and_a_lost_reply_on_the_first_call_leave_two_answers_to_the_engine() -> None:
    found = result(dataclasses.replace(keyed(KeyedStart(True)), faults=(CRASH,)))
    point = next(p for p in found.choice_points if isinstance(p, PickChoice) and p.key == 'start_answer:r')
    assert point.allowed == frozenset({'started', 'maybe_started'})


def test_a_crash_armed_after_the_first_call_may_take_a_repeat() -> None:
    case = dataclasses.replace(keyed(KeyedStart(False), Event(1, RepeatStart('r', True))), faults=(Fault(2, 'AFTER_SEND_COMMIT'),))
    found = result(case)
    point = next(p for p in found.choice_points if isinstance(p, PickChoice) and p.key == 'repeat_answer:0')
    assert point.allowed == frozenset({'replayed', 'maybe_started'})
    taken = result(case, Choices(picks={'repeat_answer:0': 'maybe_started'}))
    assert taken.signals['r'][0].outcome == 'maybe_started'
    assert not any(isinstance(p, PickChoice) and p.key == 'repeat_answer:0' for p in result(keyed(KeyedStart(False), Event(1, RepeatStart('r', True)))).choice_points)


@pytest.mark.asyncio
async def test_a_crash_armed_before_the_first_call_is_taken_by_the_start_and_the_case_passes_every_invariant() -> None:
    case = dataclasses.replace(keyed(KeyedStart(False), Event(1, RepeatStart('r', True))), faults=(CRASH,))
    seen = await observed(case)
    assert seen.driven.started_how == 'maybe_started'
    assert [e.outcome for e in seen.driven.events] == ['replayed']
    report = judge(case, seen.observation)
    assert report.passed, format_report(report)


@pytest.mark.asyncio
async def test_a_crash_armed_after_the_first_call_is_taken_by_the_repeat_and_the_case_passes_every_invariant() -> None:
    case = dataclasses.replace(keyed(KeyedStart(False), Event(1, RepeatStart('r', True))), faults=(Fault(1, 'AFTER_SEND_COMMIT'),))
    seen = await observed(case)
    report = judge(case, seen.observation)
    assert report.passed, format_report(report)
