"""The text of a refused read holds no part of the value that was refused, and the refusals are `ValueError`s."""

from __future__ import annotations

import datetime
import decimal
import enum
import uuid
from dataclasses import dataclass
from typing import Any, Literal

import pydantic
import pytest

from horsies.core.codec import CodecError, decode_bytes, encode_value

_MARKER = 'secretMARKER'


class _Color(enum.Enum):
    RED = 'red'


class _Model(pydantic.BaseModel):
    n: int


@dataclass(frozen=True)
class _Record:
    n: int


def _leak(reason: str) -> Any:
    return pytest.mark.xfail(strict=True, reason=reason)


_LITERAL_LEAK = _leak("a refused read holds no part of the value: the text names it (value 'secretMARKER' does not match Literal(...))")
_UNION_LEAK = _leak("a refused read holds no part of the value: the text names it (no union branch matched 'secretMARKER')")
_ISO_LEAK = _leak("a refused read holds no part of the value: the text names it (Invalid isoformat string: 'secretMARKER')")
_ENUM_LEAK = _leak("a refused read holds no part of the value: the text names it (invalid Color value 'secretMARKER')")
_MODEL_LEAK = _leak("a refused read holds no part of the value: the text holds the pydantic error (input_value='secretMARKER') and the chained cause is that error")

_REFUSED_READS = [
    pytest.param(f'"{_MARKER}"'.encode(), int, id='int_for_a_text'),
    pytest.param(f'["{_MARKER}"]'.encode(), list[int], id='list_member'),
    pytest.param(f'{{"a":"{_MARKER}"}}'.encode(), dict[str, int], id='dict_value'),
    pytest.param(f'{{"n":"{_MARKER}"}}'.encode(), _Record, id='record_field'),
    pytest.param(f'"{_MARKER}"'.encode(), uuid.UUID, id='uuid'),
    pytest.param(f'"{_MARKER}"'.encode(), decimal.Decimal, id='decimal'),
    pytest.param(f'"{_MARKER}!"'.encode(), bytes, id='base64_bytes'),
    pytest.param(f'"{_MARKER}"'.encode(), Literal['a', 'b'], id='literal', marks=_LITERAL_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), int | None, id='union_of_scalars', marks=_UNION_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), int | list[int], id='union_of_scalar_and_list', marks=_UNION_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.date, id='date', marks=_ISO_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.datetime, id='datetime', marks=_ISO_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), datetime.time, id='time', marks=_ISO_LEAK),
    pytest.param(f'"{_MARKER}"'.encode(), _Color, id='enum', marks=_ENUM_LEAK),
    pytest.param(f'{{"n":"{_MARKER}"}}'.encode(), _Model, id='pydantic_model', marks=_MODEL_LEAK),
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
def test_the_refusal_of_a_read_holds_no_part_of_the_value_in_its_text_or_in_its_chain(raw: bytes, target: Any) -> None:
    with pytest.raises(CodecError) as refused:
        decode_bytes(raw, target)
    for text in _texts_of_the_chain(refused.value):
        assert _MARKER not in text, text


def test_a_refused_read_of_a_wrong_type_names_the_type_that_was_found() -> None:
    with pytest.raises(CodecError, match='^expected int, got str$'):
        decode_bytes(f'"{_MARKER}"'.encode(), int)


# --- the refusals are ValueErrors ----------------------------------------------------------------------------------


def test_the_refusal_of_the_codec_is_a_value_error() -> None:
    assert issubclass(CodecError, ValueError)
    with pytest.raises(ValueError):
        encode_value(object())
    with pytest.raises(ValueError):
        decode_bytes(b'"x"', int)
    with pytest.raises(ValueError):
        decode_bytes(b'{', int)
