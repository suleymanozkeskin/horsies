# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a step, child or node ended with, in the JSON forms of the model (`model.view_json`, `model.end_json`).

The interpreters and the observer both write these forms. An outcome that the model has no form for becomes the class
`unmodelled` with its type name and text: the check then reports a difference to the model, and no code is lost.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any, Final

import perennial
from tests.e2e.generated.palette_types import (
    BoundSpec,
    GenError,
    GenNote,
    GenTight,
    RunSummary,
    WorkOut,
)

JsonObject = dict[str, Any]
"""A JSON object of the observation. Its values are JSON data of forms that this module and the model define."""

PARENT_ENDED_CAUSES: Final[frozenset[str]] = frozenset({'CANCELLED_BY_WORKFLOW_ENDING', 'CANCELLED_BY_PARENT', 'CANCELLED_BY_RUN'})
"""The cancel causes that mean "the run that made it ended": D16 says only that a handle no wait uses is cancelled at the return
and names no code; a live worker ends such a task run `CANCELLED_BY_RUN` (the test runtime never stops one at the return, because a
begun attempt finishes first). Open question `Q-CANCEL-BY-PARENT-END-CODE` (model): which of these codes a promise gives."""
_STOPPED_CAUSES: Final[frozenset[str]] = frozenset({'STOPPED_BY_WORKFLOW_CODE'})
_OPERATOR_CAUSES: Final[frozenset[str]] = frozenset({'CANCELLED_BY_OPERATOR'})
GEN_ERROR_CODE: Final = 'GEN_ERROR'
"""The code of `GenError` (`palette_types`), as an encoded declared error carries it."""


def unmodelled(what: object) -> JsonObject:  # SAFETY: `what` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """A form that the model does not have: the type name and the text, so that the difference is readable."""
    return {'class': 'unmodelled', 'type': type(what).__name__, 'text': repr(what)}


def view_of_outcome(outcome: object) -> JsonObject:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The view of a step, child or node outcome."""
    match outcome:
        case perennial.Completed():
            return {'class': 'completed'}
        case perennial.NodeNotEnded():
            return {'class': 'node_not_ended'}
        case perennial.NotCompleted(reason=reason):
            return view_of_reason(reason)
        case GenError(error_code=code):
            return {'class': 'declared_error', 'code': code}
        case perennial.EncodedError(data=data) if outcome.code == GEN_ERROR_CODE:
            assert isinstance(data, perennial.EncodedValue), data
            return {'class': 'declared_error', 'code': _error_code_of_text(data.text)}
        case _:
            return unmodelled(outcome)


def _error_code_of_text(text: str) -> str:
    """The `error_code` field of an encoded `GenError`."""
    code = json.loads(text)['error_code']
    assert isinstance(code, str), f'an encoded GenError without a code: {text}'
    return code


def view_of_reason(reason: object) -> JsonObject:  # SAFETY: `reason` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The view of the reason of a `NotCompleted`."""
    match reason:
        case perennial.FailedOutcomeReturned(detail=str() as detail):
            return {'class': 'outcome_returned', 'cause': view_of_returned_code(detail)}
        case perennial.BuiltInFailure(code=code):
            return {'class': 'system_failure', 'code': str(code)}
        case perennial.Cancelled(code=code):
            if str(code) in PARENT_ENDED_CAUSES:
                return {'class': 'cancelled', 'cause': 'parent_ended'}
            if str(code) in _STOPPED_CAUSES:
                return {'class': 'cancelled', 'cause': 'stopped'}
            if str(code) in _OPERATOR_CAUSES:
                return {'class': 'cancelled', 'cause': 'operator'}
            return unmodelled(reason)
        case perennial.NodeSkipped():
            return {'class': 'skipped'}
        case perennial.EndJoinNotMet():
            return {'class': 'end_join_not_met'}
        case _:
            return unmodelled(reason)


_RETURNED_CODE: Final = re.compile(r'failed outcome \w+ \(([A-Z0-9_]+)\)')
"""The detail of `FAILED_OUTCOME_RETURNED` names the returned outcome and its code: `the code returned the failed outcome
NotCompleted (UNHANDLED_EXCEPTION) of the call ...`."""
_SYSTEM_FAILURE_CODES: Final[frozenset[str]] = frozenset(str(code) for code in perennial.BuiltInCode)
_CANCEL_CODES: Final[frozenset[str]] = frozenset(str(code) for code in perennial.CancelCause)


def view_of_returned_code(detail: str) -> JsonObject:
    """The view of the outcome that a body returned, read from the detail of the end that this caused. A declared error
    shows only the code of its class (`GEN_ERROR`), not its own `error_code`: the form then has the class and that code."""
    found = _RETURNED_CODE.search(detail)
    if found is None:
        return {'class': 'unmodelled', 'text': detail}
    code = found.group(1)
    if code == GEN_ERROR_CODE:
        return {'class': 'declared_error', 'code': GEN_ERROR_CODE}
    if code in _CANCEL_CODES:
        return {'class': 'cancelled', 'cause': 'parent_ended' if code in PARENT_ENDED_CAUSES else 'stopped' if code in _STOPPED_CAUSES else 'operator' if code in _OPERATOR_CAUSES else code}
    if code == 'END_JOIN_NOT_MET':
        return {'class': 'end_join_not_met'}
    if code == 'FAILED_OUTCOME_RETURNED':
        return {'class': 'outcome_returned', 'cause': {'class': 'unmodelled', 'text': detail}}
    if code in _SYSTEM_FAILURE_CODES:
        return {'class': 'system_failure', 'code': code}
    return {'class': 'unmodelled', 'text': detail}


def value_json(value: object) -> object:  # SAFETY: `value` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The JSON form of a node value: the model's `node_value`."""
    match value:
        case perennial.EncodedValue(text=text):
            return json.loads(text)
        case WorkOut(path=path):
            return {'path': path}
        case RunSummary(path=path, entries=entries):
            return {'path': path, 'entries': [json.loads(entry) for entry in entries]}
        case GenNote(text=text):
            return text
        case GenTight(word=word):
            return word
        case _:
            return unmodelled(value)


def outcome_json(outcome: object) -> JsonObject:  # SAFETY: the value is an outcome of the app, of any class; the function reads it by class
    """The bound outcome of a node: its view."""
    return view_of_outcome(outcome)


def digest_of_bound(bind: Sequence[BoundSpec], values: Sequence[object], outcomes: Sequence[object]) -> str | None:
    """The canonical text of the bound inputs of a graph task node, in the form of the model's `node_inputs`, or
    `None` when the node binds nothing."""
    if not bind:
        return None
    value_iter = iter(values)
    outcome_iter = iter(outcomes)
    items: list[JsonObject] = []
    for spec in bind:
        match spec.bound:
            case 'value':
                items.append({'bound': 'value', 'node': spec.node, 'value': value_json(next(value_iter))})
            case 'outcome':
                items.append({'bound': 'outcome', 'node': spec.node, 'view': view_of_outcome(next(outcome_iter))})
    return json.dumps(items, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
