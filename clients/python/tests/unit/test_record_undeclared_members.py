# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A record with a member that its type does not name is refused at encode with the path of the member, and at decode
with the same failure. A union therefore picks the record whose fields the value has."""

from __future__ import annotations

from dataclasses import dataclass

import pydantic
import pytest

from horsies import Err, Ok
from horsies.core.codec import decode_parsed, encode_value
from horsies.core.codec_failures import MemberNotInType


@dataclass
class WorkOut:
    path: str


@dataclass
class RunSummary:
    path: str
    entries: tuple[str, ...]


@dataclass
class Line:
    quantity: int


@dataclass
class Order:
    id: int
    line: Line
    lines: list[Line]


class LineModel(pydantic.BaseModel):
    quantity: int


class OrderModel(pydantic.BaseModel):
    id: int
    line: LineModel


class OpenModel(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra='allow')
    id: int


def _refused_path(value: object) -> str:
    result = encode_value(value)
    assert isinstance(result, Err), result
    assert isinstance(result.error, MemberNotInType), result.error
    return result.error.path


def test_a_dataclass_with_a_member_set_after_construction_is_refused_with_the_member_name() -> None:
    order = Order(id=1, line=Line(quantity=1), lines=[])
    order.note = 'x'  # type: ignore[attr-defined]
    assert _refused_path(order) == 'note'


def test_the_path_of_a_member_in_a_nested_record_and_in_a_list_starts_at_the_root() -> None:
    nested = Order(id=1, line=Line(quantity=1), lines=[])
    nested.line.note = 'x'  # type: ignore[attr-defined]
    assert _refused_path(nested) == 'line.note'
    in_list = Order(id=1, line=Line(quantity=1), lines=[Line(quantity=1), Line(quantity=2)])
    in_list.lines[1].note = 'x'  # type: ignore[attr-defined]
    assert _refused_path(in_list) == 'lines[1].note'


def test_a_pydantic_model_that_allows_extra_members_is_refused_with_the_member_name() -> None:
    assert _refused_path(OpenModel(id=1, note='x')) == 'note'  # type: ignore[call-arg]


def test_a_pydantic_model_nested_in_a_dict_names_the_whole_path() -> None:
    inner = OpenModel(id=1, note='x')  # type: ignore[call-arg]
    assert _refused_path({'orders': [inner]}) == 'orders[0].note'


@pytest.mark.parametrize(
    'value',
    [
        pytest.param(Order(id=1, line=Line(quantity=1), lines=[Line(quantity=2)]), id='dataclass'),
        pytest.param(OrderModel(id=1, line=LineModel(quantity=1)), id='pydantic'),
        pytest.param(OpenModel(id=1), id='pydantic-allowing-extra-without-one'),
    ],
)
def test_a_record_with_only_the_members_of_its_type_encodes(value: object) -> None:
    assert isinstance(encode_value(value), Ok)


def test_a_pydantic_model_with_an_attribute_set_around_its_fields_is_refused_with_the_member_name() -> None:
    model = LineModel(quantity=1)
    object.__setattr__(model, 'note', 'x')
    assert _refused_path(model) == 'note'


def test_a_union_of_two_records_decodes_to_the_member_that_names_every_key() -> None:
    decoded = decode_parsed({'path': 'a', 'entries': ['x']}, WorkOut | RunSummary)
    assert isinstance(decoded, Ok), decoded
    assert decoded.value == RunSummary(path='a', entries=('x',))
    decoded_small = decode_parsed({'path': 'a'}, WorkOut | RunSummary)
    assert isinstance(decoded_small, Ok), decoded_small
    assert decoded_small.value == WorkOut(path='a')


@pytest.mark.parametrize(
    ('value', 'tp', 'member'),
    [
        pytest.param({'path': 'a', 'entries': ['x']}, WorkOut, 'entries', id='dataclass'),
        pytest.param({'quantity': 1, 'note': 'x'}, LineModel, 'note', id='pydantic'),
    ],
)
def test_a_record_decoder_refuses_a_key_that_its_type_does_not_name(value: object, tp: object, member: str) -> None:
    decoded = decode_parsed(value, tp)
    assert isinstance(decoded, Err), decoded
    assert isinstance(decoded.error, MemberNotInType), decoded.error
    assert decoded.error.path == member


def test_an_open_mapping_decoder_still_accepts_any_key() -> None:
    decoded = decode_parsed({'anything': 1}, dict[str, int])
    assert isinstance(decoded, Ok), decoded
    assert decoded.value == {'anything': 1}


def test_a_typed_dict_decoder_refuses_a_key_that_its_type_does_not_name() -> None:
    from typing import TypedDict

    class Ticket(TypedDict):
        seat: int

    decoded = decode_parsed({'seat': 1, 'extra': 2}, Ticket)
    assert isinstance(decoded, Err), decoded
    assert isinstance(decoded.error, MemberNotInType), decoded.error
    assert decoded.error.path == 'extra'
