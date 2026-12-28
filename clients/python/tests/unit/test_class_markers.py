"""The marks that Perennial sets on classes of the author, and the failure of a database step statement."""

from __future__ import annotations

import pytest

from perennial._class_markers import (
    error_code_of,
    mark_error_code,
    mark_signal,
    signal_buffer_limit_of,
    signal_match_key_rule_of,
    signal_name_of,
)
# SAFETY: the test pins the behaviour of the private unwrap helper of the caller transaction; no public name exposes it
from perennial.core.caller_tx import (
    DatabaseStatementFailed,
    StatementConnectionLost,
    StatementFailureCause,
    StatementRefusalCode,
    StatementRefusedByDatabase,
    StatementRefusedByEngine,
    _unwrap_step_outcome,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test reads the one function that makes the error
)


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


@pytest.mark.parametrize(
    ('outcome', 'cause', 'text'),
    [
        (
            {'kind': 'FAILED', 'failure': 'SERVER_REFUSED', 'message': 'boom', 'sqlstate': '23505'},
            StatementRefusedByDatabase('23505'),
            '23505: boom',
        ),
        ({'kind': 'FAILED', 'failure': 'NOT_SENT', 'message': 'boom'}, StatementConnectionLost(), 'boom'),
        ({'kind': 'FAILED', 'failure': 'OUTCOME_UNKNOWN', 'message': 'boom'}, StatementConnectionLost(), 'boom'),
        (
            {'kind': 'REFUSED', 'refusal': 'TRANSACTION_ABORTED', 'message': 'boom'},
            StatementRefusedByEngine(StatementRefusalCode.TRANSACTION_ABORTED),
            'TRANSACTION_ABORTED: boom',
        ),
        (
            {'kind': 'REFUSED', 'refusal': 'STEP_TIMEOUT_PASSED', 'message': 'boom'},
            StatementRefusedByEngine(StatementRefusalCode.STEP_TIMEOUT_PASSED),
            'STEP_TIMEOUT_PASSED: boom',
        ),
        (
            {'kind': 'REFUSED', 'refusal': 'WAKE_UP_STOPPED', 'message': 'boom'},
            StatementRefusedByEngine(StatementRefusalCode.WAKE_UP_STOPPED),
            'WAKE_UP_STOPPED: boom',
        ),
        (
            {'kind': 'REFUSED', 'refusal': 'WORKFLOW_RUN_ENDING', 'message': 'boom'},
            StatementRefusedByEngine(StatementRefusalCode.WORKFLOW_RUN_ENDING),
            'WORKFLOW_RUN_ENDING: boom',
        ),
    ],
)
def test_failed_step_statement_carries_its_cause(
    outcome: dict[str, object],  # SAFETY: the answer of the native module, a mapping of names to values of any type
    cause: StatementFailureCause,
    text: str,
) -> None:
    """A failed statement raises `DatabaseStatementFailed` with the one cause of the three that it has."""
    with pytest.raises(DatabaseStatementFailed) as failed:
        _unwrap_step_outcome(outcome)
    assert failed.value.cause == cause
    assert str(failed.value) == text
