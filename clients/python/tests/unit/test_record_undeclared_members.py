# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A record with a member that its type does not name is refused at encode with the path of the member, and at decode
with the same failure. A union therefore picks the record whose fields the value has."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import cast

import pydantic
import pytest

from perennial import Err, Ok
from perennial.core.codec import decode_parsed, encode_value
from perennial.core.codec_failures import MemberNotInType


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


def _refused_path(value: object) -> str:  # SAFETY: the cases give values of different types
    result = encode_value(value)
    assert isinstance(result, Err), result
    assert isinstance(result.error, MemberNotInType), result.error
    return result.error.path


def test_a_dataclass_with_a_member_set_after_construction_is_refused_with_the_place_of_the_member() -> None:
    order = Order(id=1, line=Line(quantity=1), lines=[])
    order.note = 'x'  # type: ignore[attr-defined]  # SAFETY: the test assigns a member that the class does not declare, to see that the encoder refuses it
    assert _refused_path(order) == '[entry 3]'


def test_the_path_of_a_member_in_a_nested_record_and_in_a_list_starts_at_the_root() -> None:
    nested = Order(id=1, line=Line(quantity=1), lines=[])
    nested.line.note = 'x'  # type: ignore[attr-defined]  # SAFETY: the test assigns a member that the class does not declare, to see that the encoder refuses it
    assert _refused_path(nested) == 'line[entry 1]'
    in_list = Order(id=1, line=Line(quantity=1), lines=[Line(quantity=1), Line(quantity=2)])
    in_list.lines[1].note = 'x'  # type: ignore[attr-defined]  # SAFETY: the test assigns a member that the class does not declare, to see that the encoder refuses it
    assert _refused_path(in_list) == 'lines[1][entry 1]'


def test_a_pydantic_model_that_allows_extra_members_is_refused_with_the_place_of_the_member() -> None:
    assert _refused_path(OpenModel(id=1, note='x')) == '[entry 1]'  # type: ignore[call-arg]  # SAFETY: the model has no member `note` in its declared fields; the test passes one on purpose


def test_a_pydantic_model_nested_in_a_dict_names_the_whole_path() -> None:
    inner = OpenModel(id=1, note='x')  # type: ignore[call-arg]  # SAFETY: the model has no member `note` in its declared fields; the test passes one on purpose
    assert _refused_path({'orders': [inner]}) == '[entry 0][0][entry 1]'


@pytest.mark.parametrize(
    'value',
    [
        pytest.param(Order(id=1, line=Line(quantity=1), lines=[Line(quantity=2)]), id='dataclass'),
        pytest.param(OrderModel(id=1, line=LineModel(quantity=1)), id='pydantic'),
        pytest.param(OpenModel(id=1), id='pydantic-allowing-extra-without-one'),
    ],
)
def test_a_record_with_only_the_members_of_its_type_encodes(value: object) -> None:  # SAFETY: the cases give values of different types
    assert isinstance(encode_value(value), Ok)


def test_a_pydantic_model_with_an_attribute_set_around_its_fields_is_refused_with_the_place_of_the_member() -> None:
    model = LineModel(quantity=1)
    object.__setattr__(model, 'note', 'x')
    assert _refused_path(model) == '[entry 1]'


def test_a_union_of_two_records_decodes_to_the_member_that_names_every_key() -> None:
    decoded = decode_parsed({'path': 'a', 'entries': ['x']}, WorkOut | RunSummary)
    assert isinstance(decoded, Ok), decoded
    assert decoded.value == RunSummary(path='a', entries=('x',))
    decoded_small = decode_parsed({'path': 'a'}, WorkOut | RunSummary)
    assert isinstance(decoded_small, Ok), decoded_small
    assert decoded_small.value == WorkOut(path='a')


@pytest.mark.parametrize(
    ('value', 'tp'),
    [
        pytest.param({'path': 'a', 'entries': ['x']}, WorkOut, id='dataclass'),
        pytest.param({'quantity': 1, 'note': 'x'}, LineModel, id='pydantic'),
    ],
)
def test_a_record_decoder_refuses_a_key_that_its_type_does_not_name(value: object, tp: object) -> None:  # SAFETY: the cases give values of different types
    decoded = decode_parsed(value, tp)
    assert isinstance(decoded, Err), decoded
    assert isinstance(decoded.error, MemberNotInType), decoded.error
    assert decoded.error.path == '[entry 1]'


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
    assert decoded.error.path == '[entry 1]'


class RenamedModel(pydantic.BaseModel):
    """A field renamed with the old name kept as a validation alias, a field read by an alias only, a field read by a key path."""

    registration_year: int = pydantic.Field(validation_alias=pydantic.AliasChoices('registration_year', 'register_year'))
    label: str = pydantic.Field(alias='Label', default='unknown')
    city: str = pydantic.Field(validation_alias=pydantic.AliasPath('address', 'city'), default='none')


class RenamedByNameModel(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(populate_by_name=True)
    label: str = pydantic.Field(alias='Label', default='unknown')


@pytest.mark.parametrize(
    ('value', 'expected'),
    [
        # SAFETY: `register_year` is an alias choice of the model field; pyright reads field names only.
        pytest.param({'register_year': 2001}, cast('Callable[..., RenamedModel]', RenamedModel)(register_year=2001), id='old-name-in-alias-choices'),
        # SAFETY: `Label` is the alias of the model field; pyright reads field names only.
        pytest.param({'registration_year': 2001, 'Label': 'x'}, cast('Callable[..., RenamedModel]', RenamedModel)(register_year=2001, Label='x'), id='alias'),
        # SAFETY: `address` is an alias path of the model field; pyright reads field names only.
        pytest.param({'registration_year': 1, 'address': {'city': 'Ulm'}}, cast('Callable[..., RenamedModel]', RenamedModel)(register_year=1, address={'city': 'Ulm'}), id='alias-path'),
    ],
)
def test_a_pydantic_decoder_reads_a_key_that_a_validation_alias_names(value: object, expected: RenamedModel) -> None:  # SAFETY: the cases give values of different types
    decoded = decode_parsed(value, RenamedModel)
    assert isinstance(decoded, Ok), decoded
    assert decoded.value == expected


def test_a_field_name_that_the_model_does_not_read_beside_its_alias_is_refused_and_a_model_that_reads_by_name_takes_it() -> None:
    refused = decode_parsed({'registration_year': 1, 'label': 'x'}, RenamedModel)
    assert isinstance(refused, Err), refused
    assert isinstance(refused.error, MemberNotInType), refused.error
    assert refused.error.path == '[entry 1]'
    taken = decode_parsed({'label': 'x'}, RenamedByNameModel)
    assert isinstance(taken, Ok), taken
    # SAFETY: `label` is the alias of the model field; pyright reads field names only.
    assert taken.value == cast('Callable[..., RenamedByNameModel]', RenamedByNameModel)(label='x')
