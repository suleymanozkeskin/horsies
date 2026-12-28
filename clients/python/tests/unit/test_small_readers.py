"""Small readers whose result comes from a check of the value, not from an exception."""

from __future__ import annotations

import pytest

from perennial._class_markers import ErrorCodeMark, error_code_mark_of
from perennial._reasons import BuiltInCode, DeadlineCause, TransientCode
from perennial.core.client_checks.bounds import is_unencodable_text
# SAFETY: the tests pin the result of this private reader; no public name exposes it
from perennial.core.codec import _reason_code_of_text  # pyright: ignore[reportPrivateUsage]


class _TextCode:
    """A class whose author set a non-text error code."""

    __perennial_error_code__ = 7


class _NoCode:
    """A class that nothing marked."""


# --- codec: the reason code of a text


def test_reason_code_of_text_gives_the_member_of_a_catalog() -> None:
    assert _reason_code_of_text(TransientCode.DATABASE_UNREACHABLE.value) is TransientCode.DATABASE_UNREACHABLE


def test_reason_code_of_text_gives_none_for_a_text_no_catalog_lists() -> None:
    assert _reason_code_of_text('NO_SUCH_REASON_CODE_ANYWHERE') is None


def test_reason_code_of_text_reads_a_member_of_a_later_catalog() -> None:
    assert _reason_code_of_text(BuiltInCode.FAILED_OUTCOME_RETURNED.value) is BuiltInCode.FAILED_OUTCOME_RETURNED


def test_reason_code_of_text_reads_a_member_of_the_last_catalog() -> None:
    member = next(iter(DeadlineCause))

    assert _reason_code_of_text(member.value) is member


# --- bounds: text that UTF-8 cannot encode


@pytest.mark.parametrize(
    ('text', 'unencodable'),
    [
        pytest.param('plain', False, id='ascii'),
        pytest.param('', False, id='empty'),
        pytest.param('caf\u00e9 \U0001f600', False, id='non_ascii_and_astral'),
        pytest.param('a\ud800b', True, id='lone_high_surrogate'),
        pytest.param('\udfff', True, id='lone_low_surrogate'),
    ],
)
def test_is_unencodable_text_is_true_for_a_lone_surrogate_only(text: str, unencodable: bool) -> None:
    assert is_unencodable_text(text) is unencodable


# --- class markers: an error code that the author set


def test_error_code_mark_keeps_a_value_that_is_no_text() -> None:
    assert error_code_mark_of(_TextCode) == ErrorCodeMark(7)


def test_error_code_mark_is_none_for_a_class_that_nothing_marked() -> None:
    assert error_code_mark_of(_NoCode) is None
