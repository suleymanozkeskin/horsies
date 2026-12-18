# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a step, child or node ended with, in the JSON forms of the model (`model.view_json`, `model.end_json`).

The interpreters and the observer both write these forms. An outcome that the model has no form for becomes the class
`unmodelled` with its type name and text: the check then reports a difference to the model, and no code is lost.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Final

import horsies
from tests.e2e.generated.palette_types import (
    BoundSpec,
    GenError,
    GenNote,
    GenTight,
    RunSummary,
    WorkOut,
)

JsonObject = dict[str, object]

_PARENT_ENDED_CAUSES: Final[frozenset[str]] = frozenset({'CANCELLED_BY_WORKFLOW_ENDING', 'CANCELLED_BY_PARENT'})
_STOPPED_CAUSES: Final[frozenset[str]] = frozenset({'STOPPED_BY_WORKFLOW_CODE'})


def unmodelled(what: object) -> JsonObject:
    """A form that the model does not have: the type name and the text, so that the difference is readable."""
    return {'class': 'unmodelled', 'type': type(what).__name__, 'text': repr(what)}


def view_of_outcome(outcome: object) -> JsonObject:
    """The view of a step, child or node outcome."""
    match outcome:
        case horsies.Completed():
            return {'class': 'completed'}
        case horsies.NodeNotEnded():
            return {'class': 'node_not_ended'}
        case horsies.NotCompleted(reason=reason):
            return view_of_reason(reason)
        case GenError(error_code=code):
            return {'class': 'declared_error', 'code': code}
        case _:
            return unmodelled(outcome)


def view_of_reason(reason: object) -> JsonObject:
    """The view of the reason of a `NotCompleted`."""
    match reason:
        case horsies.SystemFailure(code=code):
            if code == horsies.BuiltInCode.FAILED_OUTCOME_RETURNED:
                return {'class': 'outcome_returned', 'cause': {'class': 'unmodelled', 'text': reason.detail}}
            return {'class': 'system_failure', 'code': str(code)}
        case horsies.Cancelled(code=code):
            if str(code) in _PARENT_ENDED_CAUSES:
                return {'class': 'cancelled', 'cause': 'parent_ended'}
            if str(code) in _STOPPED_CAUSES:
                return {'class': 'cancelled', 'cause': 'stopped'}
            return unmodelled(reason)
        case horsies.NodeSkipped():
            return {'class': 'skipped'}
        case horsies.EndJoinNotMet():
            return {'class': 'end_join_not_met'}
        case _:
            return unmodelled(reason)


def value_json(value: object) -> object:
    """The JSON form of a node value: the model's `node_value`."""
    match value:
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


def outcome_json(outcome: object) -> JsonObject:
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
