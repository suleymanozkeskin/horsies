"""Type pin: the workflow start error variants and the retry parameter.

pyright checks this file through ``pyrightconfig.clean.json``. pytest does
not collect it (no ``test_`` prefix), and nothing calls its functions. Each
line that pyright must refuse carries an ignore comment for its rule. The
config makes an unneeded ignore comment an error, so a retry method that
accepts a refused variant, a cause that ``raise ... from`` accepts without a
match, or a field on the wrong variant fails the check.
"""

from __future__ import annotations

from horsies import (
    NoCause,
    GraphWorkflowSpec,
    RunStartAsyncContext,
    RunStartDatabaseNotConfigured,
    RunStartCommandConflict,
    RunStartEnqueueFailed,
    RunStartIdConflict,
    RunStartReleaseLineMigrationFailed,
    RunStartReleaseLineNewer,
    RunStartReleaseLineNotYetAdvanced,
    RunStartReleaseLineSuperseded,
    RunStartValidationFailed,
)


def sync_retries(
    spec: GraphWorkflowSpec[int],
    enqueue_failed: RunStartEnqueueFailed,
    async_context: RunStartAsyncContext,
    broker_not_configured: RunStartDatabaseNotConfigured,
    validation_failed: RunStartValidationFailed,
    id_conflict: RunStartIdConflict,
    command_conflict: RunStartCommandConflict,
    line_not_yet_advanced: RunStartReleaseLineNotYetAdvanced,
    line_newer: RunStartReleaseLineNewer,
    line_superseded: RunStartReleaseLineSuperseded,
    line_migration_failed: RunStartReleaseLineMigrationFailed,
) -> None:
    _ = spec.resend_start(enqueue_failed)
    _ = spec.resend_start(async_context)
    _ = spec.resend_start(line_not_yet_advanced)
    _ = spec.resend_start(line_newer)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(line_superseded)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(line_migration_failed)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(broker_not_configured)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(validation_failed)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(id_conflict)  # pyright: ignore[reportArgumentType]
    _ = spec.resend_start(command_conflict)  # pyright: ignore[reportArgumentType]


async def async_retries(
    spec: GraphWorkflowSpec[int],
    async_context: RunStartAsyncContext,
    id_conflict: RunStartIdConflict,
    command_conflict: RunStartCommandConflict,
) -> None:
    _ = await spec.resend_start_async(async_context)
    _ = await spec.resend_start_async(id_conflict)  # pyright: ignore[reportArgumentType]
    _ = await spec.resend_start_async(command_conflict)  # pyright: ignore[reportArgumentType]


def enqueue_cause_is_an_exception() -> None:
    _ = RunStartEnqueueFailed(
        message='start failed',
        retryable=True,
        workflow_name='wf',
        workflow_id='id',
        cause=ConnectionError('lost'),
    )
    _ = RunStartEnqueueFailed(
        message='start failed',
        retryable=True,
        workflow_name='wf',
        workflow_id='id',
        cause=NoCause(),  # pyright: ignore[reportArgumentType]
    )


def chain_the_enqueue_cause(enqueue_failed: RunStartEnqueueFailed) -> None:
    raise RuntimeError('start failed') from enqueue_failed.cause


def chain_the_validation_cause(validation_failed: RunStartValidationFailed) -> None:
    raise RuntimeError('refused') from validation_failed.cause  # pyright: ignore[reportGeneralTypeIssues]


def chain_the_matched_cause(validation_failed: RunStartValidationFailed) -> None:
    match validation_failed.cause:
        case NoCause():
            raise RuntimeError(validation_failed.message)
        case cause:
            raise RuntimeError(validation_failed.message) from cause


def existing_name_only_on_the_conflict(
    conflict: RunStartIdConflict,
    validation_failed: RunStartValidationFailed,
    command_conflict: RunStartCommandConflict,
) -> None:
    _ = conflict.existing_workflow_name
    _ = validation_failed.existing_workflow_name  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
    _ = command_conflict.existing_workflow_name  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
