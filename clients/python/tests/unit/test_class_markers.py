"""The marks that horsies sets on classes of the author, and the failure of a database step statement."""

from __future__ import annotations

import pytest

from horsies._class_markers import (
    error_code_of,
    mark_error_code,
    mark_signal,
    signal_buffer_limit_of,
    signal_match_key_rule_of,
    signal_name_of,
)
# SAFETY: the test pins the behaviour of the private unwrap helper of the caller transaction; no public name exposes it
from horsies.core.caller_tx import DatabaseStepFailed, _unwrap_step_outcome  # pyright: ignore[reportPrivateUsage]


class _Unmarked:
    pass


class _Marked:
    pass


class _MarkedChild(_Marked):
    pass


def test_unmarked_class_has_no_marks() -> None:
    """A class that nothing marked reads as `None` for each mark: no made-up name, code or limit."""
    assert error_code_of(_Unmarked) is None
    assert signal_name_of(_Unmarked) is None
    assert signal_buffer_limit_of(_Unmarked) is None


def test_marks_are_read_back_and_a_subclass_reads_the_mark_of_its_base() -> None:
    """The mark is a class attribute: the marked class and its subclass both read it."""
    mark_error_code(_Marked, 'SOME_CODE')
    mark_signal(_Marked, 'some_signal', 7, 'REQUIRED')
    for cls in (_Marked, _MarkedChild):
        assert error_code_of(cls) == 'SOME_CODE'
        assert signal_name_of(cls) == 'some_signal'
        assert signal_buffer_limit_of(cls) == 7
        assert signal_match_key_rule_of(cls) == 'REQUIRED'


def test_failed_step_statement_carries_its_sqlstate() -> None:
    """A failed statement raises `DatabaseStepFailed` with the SQLSTATE of the database, or `None` when it gave none."""
    with pytest.raises(DatabaseStepFailed) as with_state:
        _unwrap_step_outcome({'kind': 'FAILED', 'message': 'boom', 'sqlstate': '23505'})
    assert with_state.value.sqlstate == '23505'
    assert str(with_state.value) == '23505: boom'
    with pytest.raises(DatabaseStepFailed) as without_state:
        _unwrap_step_outcome({'kind': 'FAILED', 'message': 'boom'})
    assert without_state.value.sqlstate is None
