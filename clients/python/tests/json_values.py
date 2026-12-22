"""JSON as the tests read it: the type of a parsed document, and a reader for each form of a part.

A reader checks the form of its part and names a part that has another one. So a fixture or an answer of the core that
changed its form fails at the place that reads it."""

from __future__ import annotations

import json
from collections.abc import Iterator

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]
type JsonObject = dict[str, Json]


def parsed(text: str | bytes) -> Json:
    """The document that `text` holds."""
    document: Json = json.loads(text)
    return document


def object_of(part: Json) -> JsonObject:
    assert isinstance(part, dict), f'this part is no object: {part!r}'
    return part


def list_of(part: Json) -> list[Json]:
    assert isinstance(part, list), f'this part is no list: {part!r}'
    return part


def objects_of(part: Json) -> list[JsonObject]:
    """The items of a list of objects."""
    return [object_of(item) for item in list_of(part)]


def text_of(part: Json) -> str:
    assert isinstance(part, str), f'this part is no text: {part!r}'
    return part


def whole_number_of(part: Json) -> int:
    assert isinstance(part, int) and not isinstance(part, bool), f'this part is no whole number: {part!r}'
    return part


def objects_in(part: Json) -> Iterator[JsonObject]:
    """Each object in `part`, and `part` itself when it is one. An object comes before the objects in it."""
    match part:
        case dict():
            yield part
            for member in part.values():
                yield from objects_in(member)
        case list():
            for item in part:
                yield from objects_in(item)
        case None | bool() | int() | float() | str():
            return
