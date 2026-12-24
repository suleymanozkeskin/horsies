"""The neutral form of an outcome: the same JSON for the same answer in every client.

- An object becomes its kind (`NotSent` is `NOT_SENT`) and its public members by their snake-case names. The kind of a
  step, which is a member of a step and of its event, becomes `step_kind`. A named target has the kind of its name. A
  member with no value is left out. A state has its text form (`str(state)`) in the member `text`.
- An id, a token or a position becomes its text. A held call becomes its kind (`DEFERRED_SEND_KEYED`) and its text: the
  answer of the call is read by its kind, which the text does not show.
- A set becomes the list of its members in the order of their JSON texts.
- A duration becomes whole microseconds. A time becomes whole milliseconds since the epoch, the precision that every
  client has. Bytes become base64 text.
"""

from __future__ import annotations

import base64
import inspect
import json
import re
from collections.abc import Mapping, Sequence, Set
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Final, cast
from uuid import UUID

from horsies import DeferredCall, Error, StepKind
from tests.json_values import Json, JsonObject

_WORD_START: Final[re.Pattern[str]] = re.compile(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])')
_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)


def kind_of_class(name: str) -> str:
    """`NotSent` is `NOT_SENT`."""
    return _WORD_START.sub('_', name).upper()


# SAFETY: an outcome of any call: each arm tests the class of the value, and an object is read by its public members only.
def neutral(value: object) -> Json:
    """The neutral form of `value`, an outcome or a member of one."""
    match value:
        case Enum():
            return neutral(value.value)
        case None | bool() | int() | float() | str():
            return value
        case datetime():
            return (value - _EPOCH) // timedelta(milliseconds=1)
        case timedelta():
            return value // timedelta(microseconds=1)
        case bytes():
            return base64.b64encode(value).decode('ascii')
        case UUID():
            return str(value)
        case Mapping():
            # SAFETY: the arm tested the class; the items can be of any type, and `neutral` takes each of them.
            items = cast('Mapping[object, object]', value)
            return {str(key): neutral(item) for key, item in items.items()}
        case tuple() | list():
            # SAFETY: the arm tested the class; the items can be of any type, and `neutral` takes each of them.
            sequence = cast('Sequence[object]', value)
            return [neutral(item) for item in sequence]
        case set() | frozenset():
            # SAFETY: the arm tested the class; the items can be of any type, and `neutral` takes each of them.
            members = cast('Set[object]', value)
            return sorted((neutral(item) for item in members), key=json.dumps)
        case _:
            return _members(value)


# SAFETY: `value` is an outcome, or a member of one, that no arm of `neutral` took: an object of a public class.
def _members(value: object) -> Json:
    to_text = getattr(value, 'to_text', None)
    if callable(to_text) and not hasattr(value, 'reason'):
        text = str(to_text())
        return {'kind': kind_of_class(type(value).__name__), 'text': text} if isinstance(value, DeferredCall) else text
    found: JsonObject = {'kind': kind_of_class(type(value).__name__)}
    if type(value).__str__ is not object.__str__:
        found['text'] = str(value)
    for name, member in inspect.getmembers(value, lambda member: member is not None and not callable(member)):
        # The code of a declared error is its kind.
        is_the_kind = isinstance(value, Error) and name == 'code'
        if not name.startswith('_') and not is_the_kind:
            found['step_kind' if isinstance(member, StepKind) else name] = neutral(member)
    return found
