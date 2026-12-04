"""Typed errors of GraphWorkflowHandle operations.

Two error strategies by return type:

1. **Wrap strategy**: ``status``, ``results``, ``tasks``, ``cancel``,
   ``pause``, ``resume`` and their ``*_async`` forms, and ``pause_workflow``,
   ``resume_workflow`` and their ``*_async`` forms, return ``HandleResult[T]``. The
   error side is ``RunHandleError``: a union with one frozen variant
   per ``RunHandleErrorCode`` member other than ``INVALID_RUN_ID``.
   Every variant has ``code``, ``message``, ``retryable`` and
   ``workflow_id``. Callers match on the variant.

2. **Read strategy**: ``get``, ``result_for`` and their ``*_async`` forms
   return ``ReadResult``. A read failure is ``Err(ReadError)``, one class
   per code (``ReadWaitTimeout``, ``ReadRunNotFound``, ``ReadDatabaseError``, ...),
   apart from the outcome of the workflow or the node.

``Horsies.workflow_handle`` returns ``WorkflowHandleInvalidWorkflowId``
(``INVALID_RUN_ID``) for a workflow id text that is not a UUID.

``asyncio.CancelledError`` and programmer defects propagate.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar

from horsies._catalog.workflow_handle import (
    RunHandleErrorCode as RunHandleErrorCode,
)
from horsies._catalog.workflow_handle_errors import (
    HandleCoreError as HandleCoreError,
    RunHandleAsyncContext as RunHandleAsyncContext,
    RunHandleDatabaseOperationFailed as RunHandleDatabaseOperationFailed,
    RunHandleNotFound as RunHandleNotFound,
    RunHandleResumeRecoveryFailed as RunHandleResumeRecoveryFailed,
    RunHandleStoredDataInvalid as RunHandleStoredDataInvalid,
)
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Result


type RunHandleError = HandleCoreError
"""Every failure of a handle operation: one variant per ``RunHandleErrorCode``
member other than ``INVALID_RUN_ID``, each a class of the core's catalog."""


@dataclass(slots=True, frozen=True)
class WorkflowHandleInvalidWorkflowId:
    """The workflow id text of ``Horsies.workflow_handle`` is not a UUID. No handle was built.

    ``workflow_id_text`` is the text as given; ``cause`` is the
    ``ValueError`` of ``uuid.UUID``. The same text gives this error again.
    It is not a handle operation failure: ``RunHandleError`` does not
    hold it.
    """

    code: ClassVar[RunHandleErrorCode] = RunHandleErrorCode.INVALID_RUN_ID
    retryable: ClassVar[bool] = False
    message: str = field(repr=False)
    workflow_id_text: str
    cause: ValueError = field(repr=False)

    def failure_cause(self) -> BaseException | NoCause:
        """The exception of the cause, or ``NoCause()`` when no exception caused it.

        Use it before ``raise ... from``, an ``exc_info=`` or an error tracker
        call. It does not change the error.
        """
        return self.cause


type HandleResult[T] = Result[T, RunHandleError]
