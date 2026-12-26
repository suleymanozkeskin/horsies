"""The Python client reads every answer and every refusal that the core can make, as the record of the wire answers says.

The record (`tests/wire_answer_outcomes.py`) is shared with the TypeScript client, whose test reads the same answers."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator, Mapping
from functools import cache
from typing import Final

import pytest

import horsies
from horsies._catalog.catalog import CheckProblemCode as CoreCheckProblemCode
from tests.answer_record import NOTHING_OPEN, OutcomeKinds, RecordedAnswer, kinds_of, read_record, unread_choices
from tests.json_values import JsonObject
from tests.wire_answer_calls import CALLS
from tests.wire_answer_outcomes import (
    RECORDED,
    RECORDED_REFUSALS,
    AppFamily,
    kinds_of_spec,
    outcomes_of,
    refusal_outcomes,
    refusal_record_text,
    spec_id_of,
)

_NOT_FOR_PYTHON: Final = sorted({code.name for code in CoreCheckProblemCode} - {code.name for code in horsies.CheckProblemCode})
"""The check codes of the core that the Python client does not have."""

_NEVER_MADE: Final[Mapping[str, str]] = {
    r'\w+_in_caller .*runs = empty': 'a held call names its runs',
    r'\w+_in_caller .*<(deferred|held)>.call.verb = (task_send|task_send_batch|task_rerun|workflow_rerun)': (
        'on the horsies database an unkeyed call is written with the transaction, not held'
    ),
    r'start_workflow\w*_in_caller .*<same_database>.call.verb = (workflow_start|workflow_start_batch)': (
        'a start with no key on the horsies database is written with the transaction, not held'
    ),
    r'\w+_in_caller .*<written>.call.verb = \w+_keyed': 'a keyed call is held, not written with the transaction',
    r'\w+_in_caller .*<written>.outcome( = |<)replayed.*': 'only a keyed call finds an earlier run, and it is held',
    r'(read_attempts|wait_task_run|wait_output) .*cause = stopped_at_stop_request': 'the read names the cancel cause of the stop',
    r'read_attempts .*(claimed_at|worker_id) = absent': 'an attempt begins with a claim of a worker',
    r'wait_workflow_run .*<ended>.detail.end( = |\?<completed>.value = )absent': 'an ended run has its end and its value',
    r'wait_workflow_run .*<ended>.detail.run.ended_at = absent': 'an ended run has its end time',
    r'read_steps? .*<signal_consumed>.payload = absent': 'a stored signal has its payload',
    r'check_live .*problems = empty': 'an answer of problems lists one or more',
    r'repeat answer\.repaired<(send_task\w*|start_workflow\w*|rerun_\w+)>\.answer.*(replayed|key_replayed).*': (
        'repeat takes only calls without a key, so the core never answers a key replay'
    ),
    rf'set \d+ ({"|".join(_NOT_FOR_PYTHON)})': 'the check of another client gives this code, or no client can meet it',
}
"""The choices of a shape that the core never makes, with the cause. Each pattern names whole choices."""


@cache
def _recorded() -> Mapping[str, tuple[RecordedAnswer, ...]]:
    of_operation: dict[str, tuple[RecordedAnswer, ...]] = {}
    for one in read_record(RECORDED):
        of_operation[one.operation] = (*of_operation.get(one.operation, ()), one)
    return of_operation


@pytest.fixture(scope='module')
def runner() -> Iterator[asyncio.Runner]:
    with asyncio.Runner() as opened:
        yield opened


type RefusalOutcomes = tuple[Mapping[int, JsonObject], Mapping[str, Mapping[str, OutcomeKinds]]]


@pytest.fixture(scope='module')
def refusals(runner: asyncio.Runner) -> RefusalOutcomes:
    """The reason of each refusal record and the outcomes of each call, read once for the two tests that need them."""
    return refusal_outcomes(runner)


@pytest.mark.parametrize('operation', CALLS)
def test_each_recorded_answer_reads_to_its_recorded_outcome(runner: asyncio.Runner, operation: str) -> None:
    for one in _recorded()[operation]:
        assert outcomes_of(runner, operation, one.sample) == one.outcomes, json.dumps(one.sample.answer)


@pytest.mark.parametrize('operation', CALLS)
def test_the_spec_gives_each_call_the_outcomes_of_its_recorded_answers(operation: str) -> None:
    for one in _recorded()[operation]:
        for call, outcome in one.outcomes.items():
            assert kinds_of(outcome) in kinds_of_spec()[spec_id_of(call)], (call, outcome)


def test_each_refusal_reads_to_its_recorded_reason_and_outcome(refusals: RefusalOutcomes) -> None:
    """After a change of a refusal in the core or of a reason: run `python -m tests.wire_answer_outcomes`."""
    reasons, of_calls = refusals
    assert refusal_record_text(reasons, of_calls) == RECORDED_REFUSALS.read_text(encoding='utf-8')


def test_each_outcome_that_the_spec_gives_to_a_call_is_reached(refusals: RefusalOutcomes) -> None:
    """An outcome that no answer and no refusal reaches is one that the client never gives, whatever the spec says."""
    _, of_calls = refusals
    reached: dict[str, set[OutcomeKinds]] = {}
    for call, of_classes in of_calls.items():
        reached.setdefault(spec_id_of(call), set()).update(of_classes.values())
    for recorded in _recorded().values():
        for one in recorded:
            for call, outcome in one.outcomes.items():
                reached.setdefault(spec_id_of(call), set()).add(kinds_of(outcome))
    assert {call: kinds_of_spec()[call] - kinds for call, kinds in reached.items() if kinds_of_spec()[call] - kinds} == {}


def test_the_record_holds_every_choice_that_the_core_can_make() -> None:
    """After a change of an answer in the core: run `python -m tests.wire_answer_outcomes` and read its diff. A choice
    that no call reads is a missing arm of a decoder, or it needs its cause in `_NEVER_MADE`. A cause that explains
    nothing is wrong, or the core can make the choice now."""
    recorded = [one for of_operation in _recorded().values() for one in of_operation]
    assert unread_choices(AppFamily(refused={}), recorded, _NEVER_MADE) == NOTHING_OPEN
