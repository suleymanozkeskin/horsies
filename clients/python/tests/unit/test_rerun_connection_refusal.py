"""The caller's connection of a rerun: the refusal of a connection that
cannot carry it, before any statement runs."""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.exc import ResourceClosedError

from horsies.core.history.rerun.operations import (
    AutocommitState,
    TransactionNotUsableReason,
    RerunCommand,
    RerunEnqueuePolicy,
    TransactionNotUsable,
    _autocommit_state,  # pyright: ignore[reportPrivateUsage]
    _check_connection_state,  # pyright: ignore[reportPrivateUsage]
    _connection_refusal,  # pyright: ignore[reportPrivateUsage]
    rerun_task_in_async,
    rerun_with_trace,
)
from horsies.core.telemetry.send_telemetry import NO_TRACE_CARRIER
from horsies.core.types.result import Err, Ok

pytestmark = pytest.mark.unit


def _policy() -> RerunEnqueuePolicy:
    return RerunEnqueuePolicy(
        retention=timedelta(days=30),
        retain_rerun_input=True,
        reservation_window=timedelta(hours=24),
    )


def _command() -> RerunCommand:
    return RerunCommand(source_task_id=uuid4(), good_until=None)


def _refusal_of(
    autocommit: AutocommitState, in_transaction: bool,
) -> TransactionNotUsable:
    match _check_connection_state(autocommit, in_transaction):
        case Err(err_value=refusal):
            return refusal
        case Ok():
            raise AssertionError('the connection state was accepted')


def test_a_transaction_outside_autocommit_is_usable() -> None:
    assert _check_connection_state(AutocommitState.OFF, True) == Ok(None)


def test_autocommit_is_refused_with_subject_and_cause() -> None:
    refusal = _refusal_of(AutocommitState.ON, True)
    assert refusal.reason is TransactionNotUsableReason.AUTOCOMMIT
    assert 'rerun_task_in' in refusal.subject
    assert 'AUTOCOMMIT' in refusal.cause


def test_no_open_transaction_is_refused_with_subject_and_cause() -> None:
    refusal = _refusal_of(AutocommitState.OFF, False)
    assert refusal.reason is TransactionNotUsableReason.NO_OPEN_TRANSACTION
    assert 'no open transaction' in refusal.cause


def test_an_unreadable_autocommit_flag_is_refused() -> None:
    refusal = _refusal_of(AutocommitState.NOT_READABLE, True)
    assert refusal.reason is TransactionNotUsableReason.AUTOCOMMIT_NOT_READABLE


@pytest.mark.parametrize(
    'reason',
    [
        TransactionNotUsableReason.FAILED_TRANSACTION,
        TransactionNotUsableReason.NOT_POSTGRESQL,
        TransactionNotUsableReason.RESULT_NOT_TEXT,
    ],
)
def test_a_reason_that_the_rerun_never_gives_is_a_defect(
    reason: TransactionNotUsableReason,
) -> None:
    # The generated reason has members of the send in the caller's
    # transaction that the rerun's check never gives.
    with pytest.raises(AssertionError, match=reason.value):
        _ = _connection_refusal(reason)


def test_a_missing_driver_connection_is_refused_as_not_connected() -> None:
    refusal = _refusal_of(AutocommitState.NOT_CONNECTED, True)
    assert refusal.reason is TransactionNotUsableReason.NOT_CONNECTED


def test_autocommit_wins_over_no_open_transaction() -> None:
    refusal = _refusal_of(AutocommitState.ON, False)
    assert refusal.reason is TransactionNotUsableReason.AUTOCOMMIT


@pytest.mark.parametrize(
    ('driver_connection', 'expected'),
    [
        (SimpleNamespace(autocommit=True), AutocommitState.ON),
        (SimpleNamespace(autocommit=False), AutocommitState.OFF),
        (SimpleNamespace(), AutocommitState.NOT_READABLE),
        (None, AutocommitState.NOT_CONNECTED),
        (object(), AutocommitState.NOT_READABLE),
    ],
)
def test_the_autocommit_state_is_read_from_the_driver_connection(
    driver_connection: object, expected: AutocommitState,
) -> None:
    assert _autocommit_state(driver_connection) is expected


@pytest.mark.asyncio
async def test_the_async_rerun_runs_no_statement_on_a_refused_connection() -> None:
    connection = AsyncMock()
    connection.in_transaction = MagicMock(return_value=False)
    connection.get_raw_connection = AsyncMock(
        return_value=SimpleNamespace(dbapi_connection=SimpleNamespace(autocommit=False)),
    )

    outcome = await rerun_task_in_async(
        connection, _command(), _policy(), registered_task_codes={},
    )

    assert isinstance(outcome, TransactionNotUsable)
    assert outcome.reason is TransactionNotUsableReason.NO_OPEN_TRANSACTION
    assert connection.execute.await_count == 0


def test_the_blocking_rerun_runs_no_statement_on_a_refused_connection() -> None:
    connection = MagicMock()
    connection.in_transaction.return_value = True
    connection.connection.dbapi_connection = SimpleNamespace(autocommit=True)

    outcome = rerun_with_trace(
        connection, _command(), _policy(), NO_TRACE_CARRIER, registered_task_codes={},
    )

    assert isinstance(outcome, TransactionNotUsable)
    assert outcome.reason is TransactionNotUsableReason.AUTOCOMMIT
    assert connection.execute.call_count == 0


@pytest.mark.asyncio
async def test_the_async_rerun_refuses_a_closed_connection_as_not_connected() -> None:
    connection = AsyncMock()
    connection.in_transaction = MagicMock(side_effect=ResourceClosedError('This AsyncConnection is closed.'))
    connection.get_raw_connection = AsyncMock(
        side_effect=ResourceClosedError('This Connection is closed'),
    )

    outcome = await rerun_task_in_async(
        connection, _command(), _policy(), registered_task_codes={},
    )

    assert isinstance(outcome, TransactionNotUsable)
    assert outcome.reason is TransactionNotUsableReason.NOT_CONNECTED
    assert connection.execute.await_count == 0


def test_the_blocking_rerun_refuses_a_closed_connection_as_not_connected() -> None:
    connection = MagicMock()
    connection.in_transaction.return_value = True
    type(connection).connection = property(
        lambda _self: (_ for _ in ()).throw(ResourceClosedError('This Connection is closed')),
    )

    outcome = rerun_with_trace(
        connection, _command(), _policy(), NO_TRACE_CARRIER, registered_task_codes={},
    )

    assert isinstance(outcome, TransactionNotUsable)
    assert outcome.reason is TransactionNotUsableReason.NOT_CONNECTED
    assert connection.execute.call_count == 0


@pytest.mark.asyncio
async def test_the_async_rerun_refuses_a_connection_whose_raw_read_is_closed() -> None:
    connection = AsyncMock()
    connection.in_transaction = MagicMock(return_value=True)
    connection.get_raw_connection = AsyncMock(
        side_effect=ResourceClosedError('This Connection is closed'),
    )

    outcome = await rerun_task_in_async(
        connection, _command(), _policy(), registered_task_codes={},
    )

    assert isinstance(outcome, TransactionNotUsable)
    assert outcome.reason is TransactionNotUsableReason.NOT_CONNECTED
