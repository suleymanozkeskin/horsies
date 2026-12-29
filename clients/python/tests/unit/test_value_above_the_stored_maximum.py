"""A value whose JSON is above the size that the core stores: the encoder stops at the bound and names that cause, and a call
answers it as `VALUE_TOO_LARGE`. Each value holds many references to one text of 1 MiB, so it takes 1 MiB itself."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import Final

import pytest

import perennial
from perennial._catalog.defaults import STORED_VALUE_MAXIMUM
from perennial.core.codec import encode_value
from perennial.core.codec_failures import AboveStoredMaximum
from perennial.core.wire_sends import _encoded

_ONE_MIB: Final = 1024 * 1024
_TEXT: Final = 'x' * _ONE_MIB
_TEXTS: Final = STORED_VALUE_MAXIMUM // _ONE_MIB
"""The JSON of this many texts is above the maximum by the quotes and the commas."""


@pytest.mark.parametrize(
    'value',
    [
        pytest.param([_TEXT] * _TEXTS, id='list'),
        pytest.param({str(index): _TEXT for index in range(_TEXTS)}, id='mapping'),
        pytest.param(frozenset({(_TEXT,) * _TEXTS}), id='item-of-a-set'),
    ],
)
def test_the_encoder_names_the_bound(value: list[str] | dict[str, str] | frozenset[tuple[str, ...]]) -> None:
    assert encode_value(value) == perennial.Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))


def test_a_value_below_the_bound_encodes() -> None:
    encoded = encode_value([_TEXT] * (_TEXTS - 1))
    assert isinstance(encoded, perennial.Ok)
    assert len(encoded.value) < STORED_VALUE_MAXIMUM


@pytest.mark.parametrize(
    ('field', 'code'),
    [('input', perennial.InvalidCallCode.INPUT_REFUSED), ('payload', perennial.InvalidCallCode.PAYLOAD_REFUSED)],
)
def test_a_call_answers_value_too_large_and_keeps_its_own_code_for_every_other_cause(
    field: str, code: perennial.InvalidCallCode
) -> None:
    too_large = _encoded([_TEXT] * _TEXTS, perennial.CallName.SEND, field, code)
    assert isinstance(too_large, perennial.InvalidCall)
    assert (too_large.code, too_large.field) == (perennial.InvalidCallCode.VALUE_TOO_LARGE, field)
    assert str(STORED_VALUE_MAXIMUM) in too_large.detail

    other = _encoded('\ud800', perennial.CallName.SEND, field, code)
    assert isinstance(other, perennial.InvalidCall)
    assert (other.code, other.field) == (code, field)
