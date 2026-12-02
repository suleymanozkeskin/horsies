"""Type pin: the broker error variants and their cause fields.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it (no ``test_`` prefix), and nothing calls its functions. Each
line that pyright must refuse carries an ignore comment for its rule. The
config makes an unneeded ignore comment an error, so a variant that accepts
another code, a cause that ``raise ... from`` accepts without a match, or a
field on the wrong variant fails the check.

The enqueue path and ``Horsies.install_schema`` return a subset of
``DatabaseOperationError``. Each narrowed return type has an assignment to
its declared type, which fails when the type widens. The public methods
also have a ``DatabaseOperationFailed`` arm that must be reported as never
matched.

The mapping from a broker error to a send error takes only the enqueue
and sync-call errors. Passing an operation error to it must fail.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import assert_never
from uuid import UUID

from horsies import (
    DatabaseAsyncContext,
    DatabaseEnqueueError,
    DatabaseEnqueueFailed,
    DatabaseErrorCode,
    DatabaseIdempotencyKeyConflict,
    DatabaseInvalidInput,
    DatabaseInvalidTaskOptions,
    DatabaseOperationError,
    DatabaseOperationFailed,
    DatabasePayloadMismatch,
    DatabaseReleaseLineMigrationFailed,
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
    DatabaseReleaseLineSuperseded,
    DatabaseSchemaInstallError,
    DatabaseSyncCallError,
    Err,
    Horsies,
    NoCause,
    Ok,
    SchemaInstall,
    SchemaInstalled,
    SchemaInstallNotRun,
    TaskSendPayload,
)
from horsies.core.brokers.enqueue_task import SendKind
from horsies.core.brokers.postgres import (
    PostgresBroker,
    _async_context_err,  # pyright: ignore[reportPrivateUsage]
    _parse_enqueue_input,  # pyright: ignore[reportPrivateUsage]
)
from horsies.core.task_decorator import (
    _map_broker_err,  # pyright: ignore[reportPrivateUsage]
)
from horsies.core.types.result import Result

TASK_ID = UUID('0198c0de-0000-7000-8000-000000000001')


def operation_codes() -> None:
    _ = DatabaseOperationFailed(
        code=DatabaseErrorCode.DATABASE_PING_FAILED,
        message='ping failed',
        retryable=True,
        cause=ConnectionError('lost'),
    )
    _ = DatabaseOperationFailed(
        code=DatabaseErrorCode.ENQUEUE_FAILED,  # pyright: ignore[reportArgumentType]
        message='enqueue failed',
        retryable=True,
        cause=ConnectionError('lost'),
    )
    _ = DatabaseOperationFailed(
        code=DatabaseErrorCode.CLOSE_FAILED,
        message='close failed',
        retryable=False,
        cause=NoCause(),  # pyright: ignore[reportArgumentType]
    )


def chain_the_operation_cause(operation: DatabaseOperationFailed) -> None:
    raise RuntimeError('operation failed') from operation.cause


def chain_the_enqueue_cause(enqueue: DatabaseEnqueueFailed) -> None:
    raise RuntimeError('enqueue failed') from enqueue.cause  # pyright: ignore[reportGeneralTypeIssues]


def chain_the_refusal_cause(refused: DatabaseInvalidInput) -> None:
    raise RuntimeError('refused') from refused.cause  # pyright: ignore[reportGeneralTypeIssues]


def chain_the_matched_cause(error: DatabaseOperationError) -> None:
    match error.failure_cause():
        case NoCause():
            raise RuntimeError(error.message)
        case cause:
            raise RuntimeError(error.message) from cause


def owner_only_on_the_conflict(
    conflict: DatabaseIdempotencyKeyConflict,
    mismatch: DatabasePayloadMismatch,
) -> None:
    _ = conflict.owner_task_id
    _ = mismatch.owner_task_id  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]



async def enqueue_async_returns_only_enqueue_errors(broker: PostgresBroker) -> None:
    declared: Result[UUID, DatabaseEnqueueError] = await broker.enqueue_async(
        'report', task_id=TASK_ID, send_kind=SendKind.FIRST, sent_at=datetime.now(timezone.utc),
    )
    _ = declared
    match await broker.enqueue_async('report', task_id=TASK_ID, send_kind=SendKind.FIRST, sent_at=datetime.now(timezone.utc)):
        case Ok():
            pass
        case Err(error):
            match error:
                case DatabaseOperationFailed():  # pyright: ignore[reportUnnecessaryComparison]
                    pass
                case _:
                    pass


def enqueue_returns_only_enqueue_and_sync_call_errors(broker: PostgresBroker) -> None:
    declared: Result[UUID, DatabaseEnqueueError | DatabaseSyncCallError] = broker.enqueue(
        'report', task_id=TASK_ID, send_kind=SendKind.FIRST, sent_at=datetime.now(timezone.utc),
    )
    _ = declared
    match broker.enqueue('report', task_id=TASK_ID, send_kind=SendKind.FIRST, sent_at=datetime.now(timezone.utc)):
        case Ok():
            pass
        case Err(error):
            match error:
                case DatabaseOperationFailed():  # pyright: ignore[reportUnnecessaryComparison]
                    pass
                case _:
                    pass


async def schema_install_returns_only_the_install_errors(app: Horsies) -> None:
    declared: Result[SchemaInstall, DatabaseSchemaInstallError] = (
        await app.install_schema_async()
    )
    declared_sync: Result[SchemaInstall, DatabaseSchemaInstallError | DatabaseSyncCallError] = (
        app.install_schema()
    )
    _ = (declared, declared_sync)
    match await app.install_schema_async():
        case Ok():
            pass
        case Err(error):
            match error:
                case DatabaseEnqueueFailed():  # pyright: ignore[reportUnnecessaryComparison]
                    pass
                case _:
                    pass


def every_schema_install_answer_is_matched(answer: SchemaInstall) -> str:
    match answer:
        case SchemaInstalled(version=version):
            return f'installed at {version}'
        case SchemaInstallNotRun():
            return 'not run'
        case _ as unreachable:
            assert_never(unreachable)


def every_schema_install_variant_is_matched(
    error: DatabaseSchemaInstallError | DatabaseSyncCallError,
) -> str:
    match error:
        case DatabaseOperationFailed():
            return 'install failed'
        case DatabaseReleaseLineNotYetAdvanced():
            return 'run horsies upgrade with this build'
        case DatabaseReleaseLineNewer():
            return "run a build of the database's line"
        case DatabaseReleaseLineSuperseded(to_line=to_line):
            return f'run a build of line {to_line}'
        case DatabaseReleaseLineMigrationFailed(version=version, to_line=to_line):
            return f'fix migration {version}, then run horsies upgrade with line {to_line}'
        case DatabaseAsyncContext():
            return 'async context'
        case _ as unreachable:
            assert_never(unreachable)


def every_enqueue_variant_is_matched(
    error: DatabaseEnqueueError | DatabaseSyncCallError,
) -> str:
    match error:
        case DatabaseEnqueueFailed():
            return 'write failed or not confirmed'
        case DatabasePayloadMismatch():
            return 'payload mismatch'
        case DatabaseIdempotencyKeyConflict():
            return 'key conflict'
        case DatabaseInvalidTaskOptions():
            return 'task options refused'
        case DatabaseInvalidInput():
            return 'input refused'
        case DatabaseAsyncContext():
            return 'async context'
        case DatabaseReleaseLineNewer():
            return 'the database is on a newer line than this build'
        case DatabaseReleaseLineSuperseded():
            return 'an advance away from this build is migrating'
        case DatabaseReleaseLineNotYetAdvanced():
            return 'the database does not admit this build yet'
        case DatabaseReleaseLineMigrationFailed():
            return 'a migration of the advance failed for good'
        case _ as unreachable:
            assert_never(unreachable)


def enqueue_helpers_return_their_subsets() -> None:
    stored_input: Result[str, DatabaseInvalidInput] = _parse_enqueue_input(
        'report', None,
    )
    async_context: Err[DatabaseAsyncContext] = _async_context_err(
        'PostgresBroker.enqueue()', 'broker.enqueue_async(...)',
    )
    _ = (stored_input, async_context)


def send_mapping_refuses_the_operation_error(
    enqueue_error: DatabaseEnqueueError,
    operation_error: DatabaseOperationFailed,
    payload: TaskSendPayload,
) -> None:
    _ = _map_broker_err(enqueue_error, TASK_ID, payload)
    _ = _map_broker_err(operation_error, TASK_ID, payload)  # pyright: ignore[reportArgumentType]
