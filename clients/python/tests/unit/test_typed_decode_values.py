"""The typed decode makes a `datetime`, a `UUID` and a `Decimal` in its own fast way: each is the value that Python itself
makes from the text. Records inside records keep their fields apart, and a refusal names the place in the text."""

from __future__ import annotations

import copy
import json
import pickle
import weakref
from dataclasses import dataclass, field, make_dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import NotRequired, TypedDict, cast
from uuid import UUID, SafeUUID

import pydantic
import pytest

from perennial import _outcomes
from perennial.core import codec
from tests.codec_support import CodecError, decode_bytes
from tests.codec_support import encode_value as encode_bytes

_COMMON_FORMS = (
    '2026-12-31T23:59:59Z',
    '2026-12-31T23:59:59+00:00',
    '2026-12-31T23:59:59-00:00',
    '2026-12-31T23:59:59.5Z',
    '2026-12-31T23:59:59.123456Z',
    '2026-12-31T23:59:59.000001+05:30',
    '0001-01-01T00:00:00Z',
    '9999-12-31T23:59:59.999999-23:59',
    '2024-02-29T12:00:00+14:00',
)
_OTHER_FORMS = (
    '2026-12-31t23:59:59z',
    '2026-12-31 23:59:59Z',
    '2026-12-31T23:59:59.1234560Z',
    '2026-12-31T23:59:59.1234567Z',
    '20261231T235959Z',
    '2026-12-31T23:59Z',
    '2026-12-31T23:59:59.Z',
    '2026-12-31T23:59:59+0530',
    '2026-12-31T23:59:59+05:30:15',
)
_REFUSED_FORMS = (
    '2026-12-31T23:59:59',
    '2026-02-30T00:00:00Z',
    '2026-13-01T00:00:00Z',
    '0000-01-01T00:00:00Z',
    '2026-12-31T25:00:00Z',
    '2026-12-31T23:59:59+99:00',
    '２026-12-31T23:59:59Z',
    '',
)


def _decoded[T](text: str, target: type[T]) -> T:
    decoded = decode_bytes(json.dumps(text).encode(), target)
    assert isinstance(decoded, target), decoded
    return decoded


@pytest.mark.parametrize('text', [*_COMMON_FORMS, *_OTHER_FORMS])
def test_a_datetime_is_the_one_that_python_reads(text: str) -> None:
    expected = codec.parse_iso_datetime(text)
    decoded = _decoded(text, datetime)
    if isinstance(expected, _outcomes.Ok):
        assert (decoded, decoded.utcoffset(), decoded.fold) == (expected.value, expected.value.utcoffset(), 0)
        assert repr(decoded.tzinfo) == repr(expected.value.tzinfo)
    else:
        assert decoded == datetime(2026, 12, 31, 23, 59, 59, tzinfo=timezone.utc), 'RFC 3339 has small letters too'
    assert type(decoded) is datetime


def test_utc_is_the_one_utc_object() -> None:
    assert _decoded('2026-12-31T23:59:59Z', datetime).tzinfo is timezone.utc
    assert _decoded('2026-12-31T23:59:59+05:30', datetime).tzinfo == timezone(timedelta(hours=5, minutes=30))


@pytest.mark.parametrize('text', _REFUSED_FORMS)
def test_a_text_that_is_no_datetime_is_refused_as_python_refuses_it(text: str) -> None:
    expected = codec.parse_iso_datetime(text)
    assert isinstance(expected, _outcomes.Err), text
    with pytest.raises(CodecError) as refused:
        _decoded(text, datetime)
    assert expected.error.detail in str(refused.value)


@pytest.mark.parametrize(
    'text',
    [
        '00000000-0000-0000-0000-000000000000',
        'ffffffff-ffff-ffff-ffff-ffffffffffff',
        '01A28855-3f1c-7197-834a-8167ee210acc',
        '01a288553f1c7197834a8167ee210acc',
        'urn:uuid:01a28855-3f1c-7197-834a-8167ee210acc',
    ],
)
def test_a_uuid_is_a_whole_object_of_its_class(text: str) -> None:
    expected = UUID(text)
    decoded = _decoded(text, UUID)
    assert type(decoded) is UUID
    assert (decoded, hash(decoded), str(decoded), repr(decoded)) == (expected, hash(expected), str(expected), repr(expected))
    assert (decoded.bytes, decoded.version, decoded.is_safe) == (expected.bytes, expected.version, SafeUUID.unknown)
    assert pickle.loads(pickle.dumps(decoded)) == expected
    assert copy.deepcopy(decoded) == expected
    assert weakref.ref(decoded)() is decoded
    with pytest.raises(TypeError, match='immutable'):
        decoded.int = 1  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: the test shows that the class refuses this write


@pytest.mark.parametrize('text', ['0', '-0.00', '1.5E+3', '1e-9', '.5', '12345678901234567890.123456789', '1_000', ' 7 ', '٣'])
def test_a_finite_decimal_is_the_one_that_python_reads(text: str) -> None:
    assert _decoded(text, Decimal).as_tuple() == Decimal(text).as_tuple()


@pytest.mark.parametrize('text', ['NaN', 'nan', 'sNaN', '-NaN12', 'Infinity', '-inf', 'INF', '+iNfInItY'])
def test_a_decimal_that_is_not_finite_is_refused(text: str) -> None:
    assert not Decimal(text).is_finite()
    with pytest.raises(CodecError, match='non-finite Decimal'):
        _decoded(text, Decimal)


@dataclass(frozen=True)
class _Leaf:
    a: int
    b: str = 'default b'
    c: list[int] = field(default_factory=list[int])


@dataclass(frozen=True)
class _Branch:
    first: _Leaf
    many: list[_Leaf]
    after: int
    last: _Leaf | None = None


class _Typed(TypedDict):
    leaf: _Leaf
    count: int
    note: NotRequired[str]


class _Model(pydantic.BaseModel):
    typed: list[_Typed]
    count: int


def test_records_inside_records_keep_their_fields_apart() -> None:
    text = b"""{"after": 3, "many": [{"a": 1}, {"c": [7], "a": 2, "b": "x"}], "first": {"b": "y", "a": 0}, "last": {"a": 9, "c": [1, 2]}}"""
    assert decode_bytes(text, _Branch) == _Branch(
        first=_Leaf(0, 'y'), many=[_Leaf(1), _Leaf(2, 'x', [7])], after=3, last=_Leaf(9, c=[1, 2])
    )


def test_a_record_with_more_fields_than_a_machine_word_has_bits() -> None:
    names = [f'f{number}' for number in range(130)]
    wide = make_dataclass('Wide', [(name, int) for name in names])
    text = json.dumps({name: number for number, name in reversed(list(enumerate(names)))}).encode()
    assert decode_bytes(text, wide) == wide(*range(130))
    without_one = json.dumps({name: 1 for name in names if name != 'f129'}).encode()
    with pytest.raises(CodecError, match='f129'):
        decode_bytes(without_one, wide)


@pytest.mark.parametrize(
    ('text', 'target', 'place'),
    [
        (b'{"first": {"a": 1}, "many": [{"a": 1}, {"b": "x", "a": "no"}], "after": 1}', _Branch, 'many[1].a'),
        (b'{"first": {"a": 1, "c": [1, "no"]}, "many": [], "after": 1}', _Branch, 'first.c[1]'),
        (b'{"leaf": {"a": 1}, "count": "no"}', _Typed, 'count'),
        (b'{"count": 1, "leaf": {"a": "no"}}', _Typed, 'leaf.a'),
        (b'{"typed": [{"leaf": {"a": 1}, "count": 1}, {"leaf": {"a": "no"}, "count": 1}], "count": 1}', _Model, 'typed[1].leaf.a'),
        (b'{"typed": [], "count": "no"}', _Model, 'count'),
    ],
)
def test_a_refusal_names_the_member_that_was_read(text: bytes, target: type[object], place: str) -> None:
    with pytest.raises(CodecError) as refused:
        decode_bytes(text, target)
    assert place in str(refused.value), refused.value


def test_a_repeated_key_is_refused_also_after_a_nested_record() -> None:
    with pytest.raises(CodecError, match='repeats the key'):
        decode_bytes(b'{"first": {"a": 1}, "after": 1, "first": {"a": 1}, "many": []}', _Branch)


@dataclass(frozen=True)
class _Card:
    brand: str
    card: int


@dataclass(frozen=True)
class _Wallet:
    provider: str
    wallet: int


@dataclass(frozen=True)
class _Sale:
    state: str
    note: str
    labels: dict[str, str]
    payment: _Card | _Wallet


def _sales() -> tuple[bytes, list[_Sale]]:
    """More than 96 KiB of sales, the least input whose short texts are looked up."""
    sales = [
        _Sale(
            state=('OPEN', 'İPTAL', '高耐')[number % 3],
            note=f'note number {number} of the day',
            labels={'region': 'EU', 'id': f'n{number}'},
            payment=_Card('VISA', number) if number % 2 else _Wallet('VISA', number),
        )
        for number in range(1_500)
    ]
    encoded = encode_bytes(sales)
    assert len(encoded) > 96 * 1024
    return encoded, sales


def test_a_short_text_that_repeats_is_one_object_of_its_decode() -> None:
    encoded, sales = _sales()
    # SAFETY: `decode_bytes` with `list[_Sale]` gives a list of `_Sale`, and the comparison shows it.
    decoded, again = (cast('list[_Sale]', decode_bytes(encoded, list[_Sale])) for _ in range(2))
    assert decoded == sales
    assert again == sales
    first, card, later, other = decoded[0], decoded[1].payment, decoded[3], again[0]
    assert first.state is later.state
    assert next(iter(first.labels)) is next(iter(later.labels)), 'the key of a map'
    assert isinstance(first.payment, _Wallet) and isinstance(card, _Card)
    assert first.payment.provider is card.brand, 'two members of a union'
    assert first.state is not other.state, 'a decode keeps nothing for the next one'


def test_an_input_whose_short_texts_all_differ_keeps_each_text() -> None:
    texts = [f'{number:07d}' for number in range(12_000)]
    assert decode_bytes(json.dumps(texts).encode(), list[str]) == texts
