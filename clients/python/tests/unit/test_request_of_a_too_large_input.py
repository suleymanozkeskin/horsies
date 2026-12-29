"""The request of a durable call whose input is above the largest stored value says only that, and holds nothing of the value.
A value that does not encode for another cause stays a defect."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import Final

import pytest

import perennial
from perennial._catalog import wire_context as wc
from perennial._catalog.defaults import STORED_VALUE_MAXIMUM
from perennial.core.durable import _carried_input, encoded_step_input

_ONE_MIB: Final = 1024 * 1024
_TOO_LARGE: Final = ['x' * _ONE_MIB] * (STORED_VALUE_MAXIMUM // _ONE_MIB)
"""Many references to one text of 1 MiB; the quotes and the commas of its JSON put it above the maximum."""


def test_a_step_input_above_the_maximum_is_named_in_the_request() -> None:
    request = encoded_step_input(_TOO_LARGE, 'ctx.run_step', 'the step input', declared=list[str])
    assert request == wc.CtxRunStepReqPlainInputAboveStoredMaximum()


def test_a_carried_input_above_the_maximum_is_named_in_the_request() -> None:
    assert _carried_input(_TOO_LARGE, list[str]) == wc.CtxNewSegmentReqCarryAboveStoredMaximum()


def test_an_input_that_encodes_is_carried_as_its_json() -> None:
    assert encoded_step_input(['a'], 'ctx.run_step', 'the step input', declared=list[str]) == wc.CtxRunStepReqPlainInputJson(value=b'["a"]')
    assert _carried_input(['a'], list[str]) == wc.CtxNewSegmentReqCarryJson(value=b'["a"]')


def test_an_input_of_another_type_is_a_defect() -> None:
    with pytest.raises(perennial.PerennialDefect, match='the step input cannot be encoded'):
        encoded_step_input([1], 'ctx.run_step', 'the step input', declared=list[str])
    with pytest.raises(perennial.PerennialDefect, match='the carried input cannot be encoded'):
        _carried_input([1], list[str])
