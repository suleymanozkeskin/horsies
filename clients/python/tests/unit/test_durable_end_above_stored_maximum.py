"""A durable body whose output or error data is above the most that horsies stores: the end names which value it was, and
nothing of the value is sent. The core builds the code `RESULT_TOO_LARGE`."""

from __future__ import annotations

import horsies
from horsies.core.durable import encode_durable_return_dict

_ABOVE_THE_MAXIMUM = ['x' * (1024 * 1024)] * 257
"""257 references to one text of a mebibyte: small in memory, and above the 256 MiB maximum as JSON."""


class _TooMuch(horsies.Error, code='DURABLE_END_TOO_MUCH'):
    rows: list[str]


def test_an_output_above_the_maximum_is_not_sent() -> None:
    end = encode_durable_return_dict(horsies.Ok(_ABOVE_THE_MAXIMUM), list[str])
    assert end == {'kind': 'OUTPUT_ABOVE_STORED_MAXIMUM'}


def test_error_data_above_the_maximum_is_not_sent_and_the_end_names_the_error() -> None:
    end = encode_durable_return_dict(horsies.Err(_TooMuch(rows=_ABOVE_THE_MAXIMUM)), str)
    assert end == {'kind': 'ERROR_DATA_ABOVE_STORED_MAXIMUM', 'error_code': 'DURABLE_END_TOO_MUCH'}


def test_an_output_below_the_maximum_is_sent() -> None:
    assert encode_durable_return_dict(horsies.Ok(['a']), list[str]) == {'kind': 'COMPLETED', 'output': b'["a"]'}
