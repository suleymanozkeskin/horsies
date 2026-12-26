# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownMemberType=false
"""The JSON value type of the tests, and the reader that makes it from text."""

from __future__ import annotations

import json

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
"""What `json.loads` gives: a JSON null, boolean, number, text, array or object."""

type JsonObject = dict[str, JsonValue]
"""A JSON object with text keys."""


def json_object(value: JsonValue) -> JsonObject:
    """Checks that `value` is a JSON object and returns it narrowed."""
    assert isinstance(value, dict), f'expected a JSON object, got {type(value).__name__}'
    return value


def json_list(value: JsonValue) -> list[JsonValue]:
    """Checks that `value` is a JSON array and returns it narrowed."""
    assert isinstance(value, list), f'expected a JSON array, got {type(value).__name__}'
    return value


def json_text(value: JsonValue) -> str:
    """Checks that `value` is a JSON string and returns it narrowed."""
    assert isinstance(value, str), f'expected a JSON string, got {type(value).__name__}'
    return value


def json_int(value: JsonValue) -> int:
    """Checks that `value` is a JSON number with no fraction and returns it narrowed."""
    assert isinstance(value, int) and not isinstance(value, bool), f'expected a whole JSON number, got {value!r}'
    return value


def parse_json(text: str) -> JsonValue:
    """The JSON value of `text`. Raises `json.JSONDecodeError` when `text` is not JSON. It does not read any file."""
    return json_value_of(json.loads(text))


def json_value_of(
    parsed: object,  # SAFETY: the result of `json.loads`, which the standard library types as `Any`; the function checks each part
) -> JsonValue:
    """The same value, checked to be a JSON value. Raises `AssertionError` for a part that JSON cannot hold."""
    match parsed:
        case None | bool() | int() | float() | str():
            return parsed
        case list():
            return [json_value_of(item) for item in parsed]
        case dict():
            return {_text_key(key): json_value_of(item) for key, item in parsed.items()}
        case _:
            raise AssertionError(f'not a JSON value: {type(parsed).__name__}')


def _text_key(
    key: object,  # SAFETY: a key of a parsed JSON object, which the standard library types as `Any`
) -> str:
    assert isinstance(key, str), f'a JSON object key is text, got {type(key).__name__}'
    return key
