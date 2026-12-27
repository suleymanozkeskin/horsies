"""The answers of `ops.check_live` that the core never gives to this client are named defects, never another answer."""

from __future__ import annotations

import json

import pytest

import perennial
from tests.json_values import Json, JsonObject
from tests.wire_answer_calls import CoreStandIn, outcome_of, surface_over
from tests.wire_answer_samples import WireReplyBytes


def _check_live(answer: Json) -> object:
    reply = WireReplyBytes(json.dumps({'answer': answer}).encode('utf-8'), b'')
    return outcome_of(surface_over(CoreStandIn(True, reply)).app.ops.check_live())


def _problem(code: str) -> JsonObject:
    return {
        'code': code,
        'severity': 'PROBLEM',
        'subject': 'task charge',
        'detail': 'the detail',
        'location': {'kind': 'NO_SOURCE', 'cause': 'NOT_CAPTURED'},
        'remedy': 'the remedy',
    }


def test_a_problem_code_that_only_another_client_gives_is_a_defect_that_names_it() -> None:
    answer: Json = {'kind': 'problems', 'problems': [_problem('PANIC_STRATEGY_IS_ABORT')], 'installation': 'text', 'short_samples': []}
    with pytest.raises(perennial.PerennialDefect, match='PANIC_STRATEGY_IS_ABORT'):
        _check_live(answer)


def test_an_answer_of_problems_that_lists_none_is_a_defect_and_not_a_passed_check() -> None:
    with pytest.raises(perennial.PerennialDefect, match='listed none'):
        _check_live({'kind': 'problems', 'problems': [], 'installation': 'text', 'short_samples': []})


def test_a_listed_problem_is_read() -> None:
    answer: Json = {'kind': 'problems', 'problems': [_problem('NODE_ID_REPEATED')], 'installation': 'text', 'short_samples': []}
    found = _check_live(answer)
    assert isinstance(found, perennial.LiveCheckReport), found
    assert (*found.problems, *found.findings)[0].code is perennial.CheckProblemCode.NODE_ID_REPEATED
