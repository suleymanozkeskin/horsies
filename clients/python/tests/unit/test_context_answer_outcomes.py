"""Each call of a durable body reads every reply that the core can make, as the record of the context replies says.

The record (`tests/context_answer_outcomes.py`) is shared with the TypeScript client, whose test reads the same replies."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator, Mapping, Sequence
from functools import cache
from typing import Final

import pytest

from tests.answer_record import NOTHING_OPEN, PLAIN_VALUE, OutcomeKinds, RecordedAnswer, kinds_of, read_record, unread_choices
from tests.context_answer_calls import CONTEXT_CALLS
from tests.context_answer_outcomes import (
    DEFECT,
    EVERY_CALL,
    EVERY_INVALID_CALL,
    IN_ANOTHER_REPLY,
    RECORDED_CONTEXT,
    SUSPENDED,
    UNREADABLE_RECORD,
    ContextFamily,
    UnansweredFamily,
    cause_of_absence,
    kinds_of_spec,
    member_kinds_of_spec,
    spec_id_of,
)
from tests.json_values import Json, object_of

_NEVER_MADE: Final[Mapping[str, str]] = {
    r'record_(begin|finish) .*(= |<)(cancelled|failed|kept_running)\b.*': 'a recorded value ends with its value only',
    r'.*(outcome|answer)<(cancelled|failed)>.ended_at = absent': 'an ended step has its end time',
    r'(run_\w+|wait_\w+) .*(outcome|answer) = kept_running': 'the body of a run that ended does not run again',
    r'start_steps? answer(\[\])?.(child_workflow_run_id = present|task_run_id = absent)': 'a started step is a task run',
    r'start_child answer.(child_workflow_run_id = absent|task_run_id = present)': 'a started child is a workflow run',
    r'start_child answer.refused\?.(ended_at|error_message) = absent': 'the core ends a refused child at once, with a message',
    r'new_segment answer( = |<)(cancelled_by_end_request|completed|failed|yield)\b.*': (
        'the core answers the call with a new segment only, and the client calls every other answer a defect'
    ),
    r'read_other_run .*cause = stopped_at_stop_request': 'the read names the cancel cause of the stop',
    r'set \d+ ENDED': 'the state of an ended task run has its end, not a code',
    r'signal_or_start .*refusal<signal>.refusal(<run_ended>.end| = run_(ended|ending|of_another_definition))': (
        'the run of the key is open and of the workflow of the call: an ending or ended run gives a refusal of the key'
    ),
    r'wait_all answer<all_ended>.members = empty': 'a wait has a member',
    r'new_segment answer( = (cancelled_by_end_request|completed|failed|yield)|<failed>.error_\w+ = \w+)': (
        'the core answers a new segment, or refuses the call'
    ),
    r'.*codec_root = (held_call|schedule)': (
        'an output and a published value have the root of a task run or of a workflow run'
    ),
}
"""The choices of a shape that the core never makes, or that no call answers, with the cause. Each pattern names whole
choices."""

_ENDS_OF_A_WAKE_UP: Final = frozenset({SUSPENDED, DEFECT, UNREADABLE_RECORD})
"""What a call gives when the body does not go on after it."""

_PLACES: Final = frozenset({'FIRST', 'FIRST_OF_LIST'})
"""The outcomes of `wait_first` and `wait_first_list` that hold the answer of a member."""

_OF_ARRIVALS: Final = frozenset({OutcomeKinds('SIGNAL_RECEIVED', None), OutcomeKinds('END_REQUESTED', None)})
"""The answers of the signals that a wait names."""


@cache
def _recorded() -> Mapping[str, tuple[RecordedAnswer, ...]]:
    of_operation: dict[str, tuple[RecordedAnswer, ...]] = {}
    for one in read_record(RECORDED_CONTEXT):
        of_operation[one.operation] = (*of_operation.get(one.operation, ()), one)
    return of_operation


@pytest.fixture(scope='module')
def runner() -> Iterator[asyncio.Runner]:
    with asyncio.Runner() as opened:
        yield opened


@pytest.mark.parametrize('operation', CONTEXT_CALLS)
def test_each_recorded_answer_reads_to_its_recorded_outcome(runner: asyncio.Runner, operation: str) -> None:
    for one in _recorded()[operation]:
        assert ContextFamily().outcomes_of(runner, operation, one.sample) == one.outcomes, json.dumps(one.sample.answer)


@pytest.mark.parametrize('operation', [EVERY_CALL, EVERY_INVALID_CALL])
def test_each_reply_with_no_answer_reads_to_its_recorded_outcome(runner: asyncio.Runner, operation: str) -> None:
    for one in _recorded()[operation]:
        assert UnansweredFamily().outcomes_of(runner, operation, one.sample) == one.outcomes, json.dumps(one.sample.answer)


def _answers_of_members(outcome: Json) -> Sequence[Json]:
    """The answers of the members that the outcome of a wait holds."""
    if isinstance(outcome, list):
        return outcome
    found = object_of(outcome)
    return [found['answer']] if found['kind'] in _PLACES else []


@pytest.mark.parametrize('operation', CONTEXT_CALLS)
def test_the_spec_gives_each_call_the_outcomes_of_its_recorded_answers(operation: str) -> None:
    for one in _recorded()[operation]:
        for call, outcome in one.outcomes.items():
            if kinds_of(outcome) in _ENDS_OF_A_WAKE_UP:
                continue
            if operation in ('wait_first', 'wait_all'):
                allowed = member_kinds_of_spec(call) | _OF_ARRIVALS
                for answer in _answers_of_members(outcome):
                    assert kinds_of(answer) in allowed, (call, answer)
            elif kinds_of_spec(call):
                assert kinds_of(outcome) in kinds_of_spec(call), (call, outcome)
            else:
                assert kinds_of(outcome) in _WITH_NO_OUTCOME, (call, outcome)


_WITH_NO_OUTCOME: Final = frozenset({PLAIN_VALUE, OutcomeKinds('PENDING', None), OutcomeKinds('CHILD_PENDING', None)})
"""What the calls give for which the spec names no outcome."""


def test_each_outcome_that_the_spec_gives_to_a_call_of_a_body_is_reached() -> None:
    """An outcome that no reply reaches is one that the client never gives, whatever the spec says. An outcome with a
    cause in `cause_of_absence` needs no answer, and a cause for an outcome that an answer gives is wrong."""
    answered: dict[str, set[OutcomeKinds]] = {}
    unanswered: dict[str, set[OutcomeKinds]] = {}
    for operation, recorded in _recorded().items():
        reached = unanswered if operation in (EVERY_CALL, EVERY_INVALID_CALL) else answered
        for one in recorded:
            for call, outcome in one.outcomes.items():
                reached.setdefault(spec_id_of(call), set()).add(kinds_of(outcome))
    open_: list[str] = []
    for call in (name for calls in CONTEXT_CALLS.values() for name in calls):
        for kinds in kinds_of_spec(call):
            cause = cause_of_absence(call, kinds)
            in_answer = kinds in answered[spec_id_of(call)]
            is_missing = cause == IN_ANOTHER_REPLY and kinds not in unanswered[spec_id_of(call)]
            if in_answer == (cause is not None) or is_missing:
                open_.append(f'{spec_id_of(call)}: {kinds.outcome} {kinds.reason}')
    assert sorted(set(open_)) == []


def test_the_record_holds_every_choice_that_the_core_can_make_in_a_reply_to_a_body() -> None:
    """After a change of a context answer in the core: run `python -m tests.wire_answer_outcomes` and read its diff. A
    choice that no call reads is a missing arm of a decoder, or it needs its cause in `_NEVER_MADE`. A cause that explains
    nothing is wrong, or the core can make the choice now."""
    answers = [one for operation in CONTEXT_CALLS for one in _recorded()[operation]]
    others = [one for operation in (EVERY_CALL, EVERY_INVALID_CALL) for one in _recorded()[operation]]
    assert unread_choices(ContextFamily(), answers, _NEVER_MADE) == NOTHING_OPEN
    assert unread_choices(UnansweredFamily(), others, {}) == NOTHING_OPEN
