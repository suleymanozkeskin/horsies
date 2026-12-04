"""Typed errors of workflow start operations.

``start_workflow_async`` / ``start_workflow`` and ``GraphWorkflowSpec.start`` /
``start_async`` return ``WorkflowStartResult[GraphWorkflowHandle[T]]``. The error
side is ``WorkflowStartError``: a union with one frozen variant per
``WorkflowStartErrorCode`` member. Every variant has ``code``, ``message``,
``retryable``, ``workflow_name`` and ``workflow_id``. Callers match on the
variant.

``workflow_id`` is the id that this start used: the caller's id, or the id
minted for the start when the caller gave none.

The resend methods ``GraphWorkflowSpec.resend_start`` / ``resend_start_async`` take a
``WorkflowStartResendable`` and start the workflow again with its id.

The classes of the core's start catalog are generated from horsies-core into
``horsies._catalog.workflow_start_errors`` and re-exported here.
``WorkflowStartError`` is the generated union and
``WorkflowStartDatabaseNotConfigured``, which only this client produces.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar

from horsies._catalog.workflow_start import (
    WorkflowStartErrorCode as WorkflowStartErrorCode,
)
from horsies._catalog.workflow_start_errors import (
    WorkflowStartAsyncContext as WorkflowStartAsyncContext,
    WorkflowStartCommandConflict as WorkflowStartCommandConflict,
    WorkflowStartCoreError as WorkflowStartCoreError,
    WorkflowStartEnqueueFailed as WorkflowStartEnqueueFailed,
    WorkflowStartIdConflict as WorkflowStartIdConflict,
    WorkflowStartReleaseLineMigrationFailed as WorkflowStartReleaseLineMigrationFailed,
    WorkflowStartReleaseLineNewer as WorkflowStartReleaseLineNewer,
    WorkflowStartReleaseLineNotYetAdvanced as WorkflowStartReleaseLineNotYetAdvanced,
    WorkflowStartReleaseLineSuperseded as WorkflowStartReleaseLineSuperseded,
    WorkflowStartValidationFailed as WorkflowStartValidationFailed,
)
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Result


@dataclass(slots=True, frozen=True)
class WorkflowStartDatabaseNotConfigured:
    """The spec has no broker, so the start cannot run. Nothing ran.

    Build the spec with ``app.graph_workflow()`` or set its broker. The retry
    methods refuse this error.
    """

    code: ClassVar[WorkflowStartErrorCode] = WorkflowStartErrorCode.DATABASE_NOT_CONFIGURED
    retryable: ClassVar[bool] = False
    message: str = field(repr=False)
    workflow_name: str
    workflow_id: str

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause, or ``NoCause()`` when no exception caused it.

        Use it before ``raise ... from``, an ``exc_info=`` or an error tracker
        call. It does not change the error.
        """
        return NoCause()


type WorkflowStartError = WorkflowStartCoreError | WorkflowStartDatabaseNotConfigured
"""Every failure of a workflow start: one variant per ``WorkflowStartErrorCode``.
The classes of the core's catalog, and ``WorkflowStartDatabaseNotConfigured``,
which only this client produces."""

type WorkflowStartResendable = (
    WorkflowStartEnqueueFailed
    | WorkflowStartAsyncContext
    | WorkflowStartReleaseLineNotYetAdvanced
)
"""The variants that the retry methods accept. Each carries the id of its start.
``WorkflowStartReleaseLineNotYetAdvanced`` starts after the advance to this
build's release line settles. ``WorkflowStartReleaseLineMigrationFailed`` is
not among them: the same start is refused until an operator runs
``horsies upgrade`` again."""

type WorkflowStartResult[T] = Result[T, WorkflowStartError]
