"""The text of a refused read holds no part of the value that was refused."""

from __future__ import annotations

import datetime
import decimal
import enum
import uuid
from dataclasses import dataclass
from typing import Literal

import pydantic
import pytest

from horsies import _outcomes
from horsies.core import codec
from tests.codec_support import CodecError, decode_bytes

_MARKER = 'secretMARKER'


class _Color(enum.Enum):
    RED = 'red'


class _Model(pydantic.BaseModel):
    n: int


@dataclass(frozen=True)
class _Record:
    n: int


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


@pytest.mark.parametrize(('raw', 'target'), _REFUSED_READS)
def test_the_refusal_of_a_read_holds_no_part_of_the_value_in_its_text_or_in_its_chain(raw: bytes, target: object) -> None:  # SAFETY: the parametrized cases are Python type expressions, which the standard library has no type for
    with pytest.raises(CodecError) as refused:
        decode_bytes(raw, target)
    for text in _texts_of_the_chain(refused.value):
        assert _MARKER not in text, text


def test_a_refused_read_of_a_wrong_type_names_the_type_that_was_found() -> None:
    with pytest.raises(CodecError, match='^expected int, got str$'):
        decode_bytes(f'"{_MARKER}"'.encode(), int)


# --- the refusals are answers, not raises -------------------------------------------------------------------------


def test_the_refusal_of_the_codec_is_an_err_answer() -> None:
    assert isinstance(codec.encode_value(object()), _outcomes.Err)
    assert isinstance(codec.decode_bytes(b'"x"', int), _outcomes.Err)
    assert isinstance(codec.decode_bytes(b'{', int), _outcomes.Err)
