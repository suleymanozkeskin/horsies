"""The encode of a returned value stops at the limit of a stored value, and reads no more of the value then."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, cast

import pytest

import perennial
from perennial import Err, Ok
from perennial.core.codec import WalkWork, encode_value, encode_value_up_to, native_in_pieces, to_json_native
from perennial.core.codec_failures import TextAboveLimit
from perennial.core.compile import wrap_task_body
from perennial.core.durable import durable_return_in_pieces
from perennial.core.pieces import at_once


@dataclass(frozen=True)
class Row:
    label: str
    parts: list[int]


class _CountsItsReads(list[str]):
    """A list that counts how many of its items were read."""

    def __init__(self, items: list[str]) -> None:
        super().__init__(items)
        self.reads = 0

    def __iter__(self) -> Iterator[str]:
        for item in super().__iter__():
            self.reads += 1
            yield item


VALUES: list[object] = [
    None,
    True,
    12,
    1.5,
    'a "text" with \u00e9',
    [],
    {},
    [1, [2, [3]], {'a': None}],
    {'key': 'value', 'other': [1.5, False]},
    [Row('x', [1, 2]), Row('', [])],
]


@pytest.mark.parametrize('value', VALUES, ids=repr)
def test_the_counted_size_is_never_above_the_size_of_the_text(value: object) -> None:  # SAFETY: a value of any type that the walk takes
    """The walk may only refuse what the core refuses too."""
    work = WalkWork(limit=None)
    native = at_once(native_in_pieces(value, work), None)
    assert native == to_json_native(value)
    assert isinstance(native, Ok)
    # The count holds the separator of the value itself, which a whole text does not have.
    assert work.size_at_least - 1 <= len(json.dumps(native.value, separators=(',', ':'), ensure_ascii=False).encode())


def test_the_walk_stops_at_the_limit_and_reads_no_more_items() -> None:
    value = _CountsItsReads(['x' * 100] * 1_000)
    stopped = encode_value_up_to(1_000, value)
    assert stopped == Err(TextAboveLimit(1_000))
    assert value.reads == 10


def test_a_long_text_alone_is_above_the_limit() -> None:
    assert encode_value_up_to(1_000, 'x' * 2_000) == Err(TextAboveLimit(1_000))


@pytest.mark.parametrize('value', [*VALUES, 'plain text'], ids=repr)
def test_a_value_whose_text_is_as_long_as_the_limit_is_encoded(value: object) -> None:  # SAFETY: a value of any type that the walk takes
    text = encode_value(value)
    assert isinstance(text, Ok)
    assert encode_value_up_to(len(text.value), value) == text


def test_a_plain_text_that_is_one_byte_longer_than_the_limit_is_refused() -> None:
    assert encode_value_up_to(11, 'plain text') == Err(TextAboveLimit(11))


def _end_of(body: Callable[..., object], text_limit: int) -> dict[str, Any]:  # SAFETY: the answer of a body for the bridge, a mapping with values of several types
    task = SimpleNamespace(_body=body, _input_type=type(None), _ok_type=list[str], name='limited')
    runner, _ = wrap_task_body(cast('Any', task), text_limit=text_limit)  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads
    attempt = SimpleNamespace(
        origin=None, root_origin=None, retention_class_id=1, enter_end_path=lambda: 'ENTERED', task_run_id=str(uuid.uuid4()), attempt=1, task_name='limited', worker_id=None,
        operation_key='key', fencing_token=1,
    )
    return cast('dict[str, Any]', runner(attempt, b'null'))  # SAFETY: the runner of a `def` body answers a mapping


def _returns_100_kilobytes(_attempt: object, _input: object) -> Ok[list[str]]:  # SAFETY: the body takes what the runner passes, and reads neither
    return Ok(['x' * 100] * 1_000)


def test_a_body_that_returns_more_than_the_limit_ends_result_too_large() -> None:
    end = _end_of(_returns_100_kilobytes, 1_000)
    assert (end['kind'], end['error_code']) == ('DECLARED_ERROR', 'RESULT_TOO_LARGE')
    assert '1000 bytes' in end['error_message']


class _TooMuch(perennial.Error, code='LIMIT_TOO_MUCH'):
    rows: list[str]


def test_error_data_above_the_limit_ends_result_too_large_and_names_what_it_was() -> None:
    def fails(_attempt: object, _input: object) -> Err[_TooMuch]:  # SAFETY: the body takes what the runner passes, and reads neither
        return Err(_TooMuch(rows=['x' * 100] * 1_000))

    end = _end_of(fails, 1_000)
    assert (end['kind'], end['error_code']) == ('DECLARED_ERROR', 'RESULT_TOO_LARGE')
    assert 'data of the declared error' in end['error_message']


def test_a_durable_body_above_the_limit_ends_with_the_kind_that_the_core_makes_result_too_large() -> None:
    rows = _CountsItsReads(['x' * 100] * 1_000)
    output = at_once(durable_return_in_pieces(Ok(rows), list[str], text_limit=1_000), None)
    assert output == {'kind': 'OUTPUT_ABOVE_STORED_MAXIMUM'}
    assert rows.reads == 10
    data = at_once(durable_return_in_pieces(Err(_TooMuch(rows=['x' * 100] * 1_000)), str, text_limit=1_000), None)
    assert data == {'kind': 'ERROR_DATA_ABOVE_STORED_MAXIMUM', 'error_code': 'LIMIT_TOO_MUCH'}
