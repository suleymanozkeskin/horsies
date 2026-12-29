"""A body whose value is above the most that Perennial stores: the end names which value it was, and nothing of the value is
sent. The core builds the code `RESULT_TOO_LARGE`."""

from __future__ import annotations

import perennial
from perennial._outcome_support import FailedOutcomeReturned
from perennial.core.durable import durable_return_in_pieces
from perennial.core.pieces import at_once
from perennial.core.returned_outcome import returned_outcome_end

_ABOVE_THE_MAXIMUM = ['x' * (1024 * 1024)] * 257
"""257 references to one text of a mebibyte: small in memory, and above the 256 MiB maximum as JSON."""

_RETURNED = FailedOutcomeReturned(call='STEP', outcome_type='_TooMuch', reason_code='BODY_END_TOO_MUCH')
_NAMES = {'call': 'STEP', 'outcome': '_TooMuch', 'reason_code': 'BODY_END_TOO_MUCH'}


class _TooMuch(perennial.Error, code='BODY_END_TOO_MUCH'):
    rows: list[str]


def test_an_output_of_a_durable_body_above_the_maximum_is_not_sent() -> None:
    end = at_once(durable_return_in_pieces(perennial.Ok(_ABOVE_THE_MAXIMUM), list[str]), None)
    assert end == {'kind': 'OUTPUT_ABOVE_STORED_MAXIMUM'}


def test_error_data_of_a_durable_body_above_the_maximum_is_not_sent_and_the_end_names_the_error() -> None:
    end = at_once(durable_return_in_pieces(perennial.Err(_TooMuch(rows=_ABOVE_THE_MAXIMUM)), str), None)
    assert end == {'kind': 'ERROR_DATA_ABOVE_STORED_MAXIMUM', 'error_code': 'BODY_END_TOO_MUCH'}


def test_an_output_of_a_durable_body_below_the_maximum_is_sent() -> None:
    assert at_once(durable_return_in_pieces(perennial.Ok(['a']), list[str]), None) == {'kind': 'COMPLETED', 'output': b'["a"]'}


def test_a_returned_outcome_whose_data_is_above_the_maximum_is_named_and_its_data_is_not_sent() -> None:
    end = returned_outcome_end(_TooMuch(rows=_ABOVE_THE_MAXIMUM), _RETURNED)
    assert end == {'kind': 'RETURNED_CAUSE_ABOVE_STORED_MAXIMUM', **_NAMES}


def test_a_returned_outcome_below_the_maximum_is_sent_with_its_data() -> None:
    end = returned_outcome_end(_TooMuch(rows=['a']), _RETURNED)
    data = end.pop('error_data')
    assert isinstance(data, bytes) and b'BODY_END_TOO_MUCH' in data
    assert end == {'kind': 'FAILED_OUTCOME_RETURNED', **_NAMES}
