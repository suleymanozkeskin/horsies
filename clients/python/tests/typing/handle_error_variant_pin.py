# pyright: reportPrivateUsage=false
"""Type pin: the workflow handle error variants, their cause fields, and the handle id.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it (no ``test_`` prefix), and nothing calls its functions. Each
line that pyright must refuse carries an ignore comment for its rule. The
config makes an unneeded ignore comment an error, so a cause that
``raise ... from`` accepts without a match, a cause field that accepts
``NoCause()``, or an async status read that can return ``ASYNC_CONTEXT``
fails the check. A handle id is a ``UUID``: a text goes through
``Horsies.workflow_handle``, whose error is not a handle operation failure.
"""

from __future__ import annotations

import uuid

from horsies import (
    RunHandleAsyncContext,
    RunHandleDatabaseOperationFailed,
    WorkflowHandleInvalidWorkflowId,
    RunHandleError,
    RunHandleResumeRecoveryFailed,
    RunHandleStoredDataInvalid,
    RunHandleNotFound,
    Horsies,
    NoCause,
    GraphWorkflowHandle,
)
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.types.result import Err, Ok, is_err


def causes_are_exceptions() -> None:
    _ = RunHandleDatabaseOperationFailed(
        message='read failed',
        retryable=True,
        run_id='id',
        cause=ConnectionError('lost'),
    )
    _ = RunHandleDatabaseOperationFailed(
        message='read failed',
        retryable=True,
        run_id='id',
        cause=NoCause(),  # pyright: ignore[reportArgumentType]
    )
    _ = RunHandleStoredDataInvalid(
        message='stored data invalid',
        run_id='id',
        cause=NoCause(),  # pyright: ignore[reportArgumentType]
    )
    _ = RunHandleResumeRecoveryFailed(
        message='recovery failed',
        run_id='id',
        cause=NoCause(),  # pyright: ignore[reportArgumentType]
    )


def chain_the_database_cause(failed: RunHandleDatabaseOperationFailed) -> None:
    raise RuntimeError('read failed') from failed.cause


def chain_a_cause_without_a_match(error: RunHandleError) -> None:
    raise RuntimeError('failed') from error.exception  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]


def chain_the_matched_cause(error: RunHandleError) -> None:
    match error:
        case RunHandleDatabaseOperationFailed(cause=cause):
            raise RuntimeError(error.message) from cause
        case RunHandleStoredDataInvalid(cause=cause):
            raise RuntimeError(error.message) from cause
        case RunHandleResumeRecoveryFailed(cause=cause):
            raise RuntimeError(error.message) from cause
        case RunHandleNotFound() | RunHandleAsyncContext():
            raise RuntimeError(error.message)


async def async_status_read_has_no_async_context(
    handle: GraphWorkflowHandle[int],
) -> None:
    result = await handle._status()
    if is_err(result):
        match result.err_value:
            case RunHandleAsyncContext():  # pyright: ignore[reportUnnecessaryComparison]
                pass
            case _:
                pass


def the_handle_id_is_a_uuid(broker: PostgresBroker) -> None:
    _ = GraphWorkflowHandle[int](workflow_id=uuid.UUID(int=1), broker=broker)
    _ = GraphWorkflowHandle[int](
        workflow_id='3c9e1f4a-6b2d-4c58-8e71-0a1b2c3d4e5f',  # pyright: ignore[reportArgumentType]
        broker=broker,
    )


def a_workflow_id_text_goes_through_the_app(app: Horsies) -> uuid.UUID:
    match app.workflow_handle('3c9e1f4a-6b2d-4c58-8e71-0a1b2c3d4e5f'):
        case Ok(ok_value=handle):
            return handle.workflow_id
        case Err(err_value=WorkflowHandleInvalidWorkflowId(cause=cause) as refused):
            raise RuntimeError(refused.message) from cause


def an_invalid_id_is_not_a_handle_operation_failure(error: RunHandleError) -> None:
    match error:
        case WorkflowHandleInvalidWorkflowId():  # pyright: ignore[reportUnnecessaryComparison]
            pass
        case _:
            pass
