"""The text of a refused read or write holds no part of the value that was refused: no text, no number, no key of a mapping and
no name of a member that the type does not declare. It names the place by declared names and by positions."""

from __future__ import annotations

import datetime
import decimal
import enum
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Literal, TypedDict, cast, get_args

import pydantic
import pydantic.dataclasses
import pytest
from pydantic_core import core_schema

from perennial import _outcomes
from perennial.core import codec
from perennial.core.codec_failures import (
    CoreRefusedValue,
    DatetimeNotTimezoneAware,
    MemberNotInType,
    NumberNotFinite,
    ObjectKeyNotText,
    TypeCannotCrossWire,
)
from perennial.core.exception_text import exception_message
from perennial.core.pydantic_rules import RULES_THAT_SHOW_NO_INPUT, rule_text
from tests.codec_support import CodecError, decode_bytes

_MARKER = 'secretMARKER'
_NUMBER = 7316498205


class _Color(enum.Enum):
    RED = 'red'


class _Model(pydantic.BaseModel):
    n: int


@dataclass(frozen=True)
class _Record:
    n: int


class _Prices(pydantic.BaseModel):
    """Its validator refuses a value that the codec reads: the place that pydantic gives holds the key of the mapping."""

    prices: dict[str, Annotated[int, pydantic.Field(gt=0)]]


class _ShortNames(pydantic.BaseModel):
    by_name: dict[Annotated[str, pydantic.Field(max_length=3)], int]


class _Named(TypedDict):
    n: int


@dataclass(frozen=True)
class _Order:
    prices: dict[str, int]


class _OpenModel(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra='allow')
    n: int


@pydantic.dataclasses.dataclass
class _ModelDataclass:
    """Its constructor raises the refusal of pydantic."""

    prices: dict[str, Annotated[int, pydantic.Field(gt=0)]]


@dataclass(frozen=True)
class _ChecksItself:
    """Its constructor asks a pydantic model."""

    prices: dict[str, int]

    def __post_init__(self) -> None:
        _ = _Prices(prices=self.prices)


_REFUSED_READS = [
    pytest.param(f'"{_MARKER}"'.encode(), int, id='int_for_a_text'),
    pytest.param(f'["{_MARKER}"]'.encode(), list[int], id='list_member'),
    pytest.param(f'{{"a":"{_MARKER}"}}'.encode(), dict[str, int], id='dict_value'),
    pytest.param(f'{{"n":"{_MARKER}"}}'.encode(), _Record, id='record_field'),
    pytest.param(f'"{_MARKER}"'.encode(), uuid.UUID, id='uuid'),
    pytest.param(f'"{_MARKER}"'.encode(), decimal.Decimal, id='decimal'),
    pytest.param(f'"{_MARKER}!"'.encode(), bytes, id='base64_bytes'),
    pytest.param(f'"{_MARKER}"'.encode(), Literal['a', 'b'], id='literal'),
    pytest.param(f'"{_MARKER}"'.encode(), int | None, id='union_of_scalars'),
    pytest.param(f'"{_MARKER}"'.encode(), int | list[int], id='union_of_scalar_and_list'),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.date, id='date'),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.datetime, id='datetime'),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.time, id='time'),
    pytest.param(f'"{_MARKER}"'.encode(), _Color, id='enum'),
    pytest.param(f'{{"n":"{_MARKER}"}}'.encode(), _Model, id='pydantic_model'),
    pytest.param(f'"ü{_MARKER}"'.encode(), bytes, id='base64_bytes_with_a_letter_that_is_not_ascii'),
    pytest.param(f'{_NUMBER}'.encode(), str, id='number_for_a_text'),
    pytest.param(f'{_NUMBER}'.encode(), Literal['a', 'b'], id='number_for_a_literal'),
    pytest.param(f'{_NUMBER}'.encode(), _Color, id='number_for_an_enum'),
    pytest.param(f'{_NUMBER}'.encode(), str | list[str], id='number_for_a_union'),
    pytest.param(f'{{"{_MARKER}":"x"}}'.encode(), dict[str, int], id='key_of_a_mapping'),
    pytest.param(f'{{"prices":{{"{_MARKER}":"x"}}}}'.encode(), _Order, id='key_of_a_mapping_in_a_record'),
    pytest.param(f'{{"{_MARKER}":1}}'.encode(), dict[Literal['a'], int], id='key_that_does_not_fit_its_type'),
    pytest.param(f'{{"{_MARKER}":"x"}}'.encode(), int | dict[str, int], id='key_of_a_mapping_in_a_union'),
    pytest.param(f'{{"n":1,"{_MARKER}":{_NUMBER}}}'.encode(), _Record, id='unknown_member_of_a_dataclass'),
    pytest.param(f'{{"n":1,"{_MARKER}":{_NUMBER}}}'.encode(), _Named, id='unknown_member_of_a_typed_dict'),
    pytest.param(f'{{"n":1,"{_MARKER}":{_NUMBER}}}'.encode(), _Model, id='unknown_member_of_a_pydantic_model'),
    pytest.param(f'{{"prices":{{"{_MARKER}":-{_NUMBER}}}}}'.encode(), _Prices, id='key_in_the_place_of_a_pydantic_problem'),
    pytest.param(f'{{"by_name":{{"{_MARKER}":1}}}}'.encode(), _ShortNames, id='key_that_a_pydantic_rule_refuses'),
    pytest.param(f'{{"prices":{{"{_MARKER}":-{_NUMBER}}}}}'.encode(), _ModelDataclass, id='key_and_number_that_a_pydantic_dataclass_refuses'),
    pytest.param(f'{{"prices":{{"{_MARKER}":-{_NUMBER}}}}}'.encode(), _ChecksItself, id='key_and_number_that_a_constructor_refuses'),
    pytest.param(f'"{_MARKER}'.encode(), str, id='bytes_that_are_no_json'),
    pytest.param(b'"\xff' + _MARKER.encode() + b'"', str, id='bytes_that_are_no_utf8'),
]


def _texts_of_the_chain(error: BaseException) -> list[str]:
    texts: list[str] = []
    seen: set[int] = set()
    pending: list[BaseException | None] = [error]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        texts.extend([str(current), repr(current)])
        pending.extend([current.__cause__, current.__context__])
    return texts


def _assert_no_part_of_the_value_in(texts: list[str]) -> None:
    for text in texts:
        assert _MARKER not in text and str(_NUMBER) not in text and '0xff' not in text and '\\xfc' not in text, text


@pytest.mark.parametrize(('raw', 'target'), _REFUSED_READS)
def test_the_refusal_of_a_read_holds_no_part_of_the_value_in_its_text_or_in_its_chain(raw: bytes, target: object) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    with pytest.raises(CodecError) as refused:
        decode_bytes(raw, target)
    _assert_no_part_of_the_value_in(_texts_of_the_chain(refused.value))


@pytest.mark.parametrize(
    ('raw', 'target', 'text'),
    [
        pytest.param(b'{"a":1,"b":"x"}', dict[str, int], '[entry 1]: expected int, got str', id='entry_of_a_mapping'),
        pytest.param(b'{"prices":{"a":1,"b":"x"}}', _Order, 'prices[entry 1]: expected int, got str', id='entry_of_a_mapping_in_a_record'),
        pytest.param(b'{"a":1,"b":1}', dict[Literal['a'], int], "[key of entry 1]: a str does not match Literal('a',)", id='key'),
        pytest.param(b'{"n":1,"b":1}', _Record, '[entry 1]: the member is not named by its type, so it would be dropped', id='unknown_member'),
        pytest.param(b'{"prices":{"a":1,"b":-1}}', _Prices, '_Prices validation failed: prices[entry 1]: Input should be greater than 0', id='entry_that_a_pydantic_rule_refuses'),
        pytest.param(
            b'{"prices":{"a":1,"b":-1}}',
            _ModelDataclass,
            '_ModelDataclass refused the value: prices[entry 1]: Input should be greater than 0',
            id='entry_that_a_pydantic_dataclass_refuses',
        ),
    ],
)
def test_a_refused_read_names_an_entry_of_a_mapping_and_an_unknown_member_by_position(raw: bytes, target: object, text: str) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    with pytest.raises(CodecError) as refused:
        decode_bytes(raw, target)
    assert str(refused.value) == text


_REFUSED_WRITES = [
    pytest.param({_MARKER: object()}, '[entry 0]', id='key_of_a_mapping'),
    pytest.param({'a': 1, _MARKER: float('nan')}, '[entry 1]', id='key_of_a_number_that_is_not_finite'),
    pytest.param(_Order(prices={_MARKER: cast('int', object())}), 'prices[entry 0]', id='key_of_a_mapping_in_a_record'),  # SAFETY: the value does not fit its declared type on purpose; a dataclass does not check it
    pytest.param([{_MARKER: {_MARKER: datetime.datetime(2030, 1, 1)}}], '[0][entry 0][entry 0]', id='key_in_a_key'),
    pytest.param({_MARKER: _MARKER + '\ud800'}, '[entry 0]', id='text_that_utf8_cannot_write'),
    pytest.param({'a': {_MARKER + '\ud800': 1}}, '[entry 0]', id='key_that_utf8_cannot_write'),
    pytest.param({_Record(n=1), _MARKER + '\ud800'}, None, id='set_with_a_text_that_utf8_cannot_write'),
    pytest.param({_NUMBER: 1}, '', id='key_that_is_a_number'),
    pytest.param(_OpenModel.model_validate({'n': 1, _MARKER: _NUMBER}), '[entry 1]', id='extra_member_of_a_pydantic_model'),
]


@pytest.mark.parametrize(('value', 'place'), _REFUSED_WRITES)
def test_the_refusal_of_a_write_holds_no_part_of_the_value_and_names_the_place_by_position(value: object, place: str | None) -> None:  # SAFETY: the cases give user values of different types
    refused = codec.encode_value(value)
    assert isinstance(refused, _outcomes.Err), refused
    _assert_no_part_of_the_value_in([refused.error.message, repr(refused.error)])
    match refused.error:
        case ObjectKeyNotText(path=path) | TypeCannotCrossWire(path=path) | NumberNotFinite(path=path) | DatetimeNotTimezoneAware(path=path):
            assert path == place
        case CoreRefusedValue(path=path) | MemberNotInType(path=path):
            assert place is None or path == place
        case _:
            pytest.fail(f'another refusal: {refused.error!r}')


# --- the text of a pydantic refusal in a body ---------------------------------------------------------------------


class _Cat(pydantic.BaseModel):
    kind: Literal['cat']


class _Dog(pydantic.BaseModel):
    kind: Literal['dog']


class _Visit(pydantic.BaseModel):
    """Refusals of each kind whose text or place shows a part of the input."""

    model_config = pydantic.ConfigDict(extra='forbid')
    prices: dict[str, int] = {}
    by_number: dict[int, int] = {}
    pet: Annotated[_Cat | _Dog, pydantic.Field(discriminator='kind')] | None = None
    visit_id: uuid.UUID | None = None


@pytest.mark.parametrize(
    ('members', 'text'),
    [
        pytest.param({'prices': {_MARKER: 'x'}}, 'prices[an entry]: Input should be a valid integer, unable to parse string as an integer', id='key'),
        pytest.param({'by_number': {_NUMBER: 'x'}}, 'by_number[an entry]: Input should be a valid integer, unable to parse string as an integer', id='number_key'),
        pytest.param({_MARKER: 1}, '<root>: Extra inputs are not permitted', id='unknown_member'),
        pytest.param({'pet': {'kind': _MARKER}}, "pet: Input tag found using 'kind' does not match any of the expected tags: 'cat', 'dog'", id='tag'),
        pytest.param({'visit_id': _MARKER}, 'visit_id: Input should be a valid UUID', id='uuid'),
        pytest.param({'visit_id': _NUMBER}, 'visit_id: UUID input should be a string, bytes or UUID object', id='number_for_a_uuid'),
    ],
)
def test_the_text_of_a_model_refusal_in_a_body_holds_no_part_of_the_input(members: dict[str, object], text: str) -> None:  # SAFETY: the cases give inputs that the model refuses, of any type
    with pytest.raises(pydantic.ValidationError) as refused:
        _ = _Visit.model_validate(members)
    assert exception_message(refused.value) == f'validation failed: {text}'


def test_each_rule_of_pydantic_shows_no_input_or_has_a_text_of_its_own() -> None:
    texts_of_their_own = {'union_tag_invalid', 'uuid_parsing', 'bytes_invalid_encoding', 'timezone_offset'}
    assert set(get_args(core_schema.ErrorType)) - texts_of_their_own <= RULES_THAT_SHOW_NO_INPUT
    assert texts_of_their_own.isdisjoint(RULES_THAT_SHOW_NO_INPUT)


@pytest.mark.parametrize(
    ('problem', 'text'),
    [
        pytest.param({'type': 'timezone_offset', 'msg': _MARKER, 'ctx': {'tz_expected': 60, 'tz_actual': _NUMBER}}, 'Timezone offset of 60 required', id='offset'),
        pytest.param({'type': 'bytes_invalid_encoding', 'msg': _MARKER, 'ctx': {'encoding': 'base64'}}, 'Data should be valid base64', id='encoding'),
        pytest.param({'type': 'timezone_offset', 'msg': _MARKER}, 'Input should follow the rule timezone_offset of pydantic', id='rule_with_other_facts'),
        pytest.param({'type': 'too_rich', 'msg': 'the words of the program'}, 'the words of the program', id='error_type_of_the_program'),
    ],
)
def test_a_rule_text_shows_the_words_of_the_program_and_no_part_of_the_input(problem: Mapping[str, object], text: str) -> None:  # SAFETY: a problem of pydantic holds values of any type
    assert rule_text(problem) == text


def test_a_rule_that_only_another_version_of_pydantic_has_is_named_without_its_text(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core_schema, 'ErrorType', Literal['rule_of_another_version'])
    assert rule_text({'type': 'rule_of_another_version', 'msg': _MARKER}) == 'Input should follow the rule rule_of_another_version of pydantic'


def test_a_refusal_of_a_type_with_no_model_class_names_its_rule_and_no_place() -> None:
    with pytest.raises(pydantic.ValidationError) as refused:
        _ = pydantic.TypeAdapter(dict[str, int]).validate_python({_MARKER: 'x'})
    assert exception_message(refused.value) == 'validation failed: <root>: Input should be a valid integer, unable to parse string as an integer'


def test_a_refused_read_of_a_wrong_type_names_the_type_that_was_found() -> None:
    with pytest.raises(CodecError, match='^expected int, got str$'):
        decode_bytes(f'"{_MARKER}"'.encode(), int)


# --- the refusals are answers, not raises -------------------------------------------------------------------------


def test_the_refusal_of_the_codec_is_an_err_answer() -> None:
    assert isinstance(codec.encode_value(object()), _outcomes.Err)
    assert isinstance(codec.decode_bytes(b'"x"', int), _outcomes.Err)
    assert isinstance(codec.decode_bytes(b'{', int), _outcomes.Err)
