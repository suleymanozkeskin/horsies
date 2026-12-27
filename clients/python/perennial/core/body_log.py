"""The log record of code of the app that raised. The stored end of a body holds the type and the text of the exception; the
record adds the traceback, which no stored value holds."""

from __future__ import annotations

import logging
import types
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

import perennial._core as _core
from perennial._runs import TaskRunId, WorkflowRunId
from perennial.core.exception_text import exception_report

WORKER_LOGGER_NAME: Final[str] = 'perennial.worker'
"""The logger of the work of a worker (`LoggerName::Worker` of `bridge/src/logging/names.rs`)."""


@dataclass(frozen=True, slots=True)
class AppCode:
    """Code of the app that Perennial calls. `text` names it for a reader. `fields` are the correlation fields of its log
    records, with the names that the records of the core use."""

    text: str
    fields: Mapping[str, str | int] = types.MappingProxyType({})


def log_raised(code: AppCode, error: BaseException, *, logger_name: str = WORKER_LOGGER_NAME) -> None:
    """Writes one ERROR record: which code raised, and the report of the exception. Effects: the log only."""
    logger = logging.getLogger(logger_name)
    logger.error('%s raised %s\n%s', code.text, type(error).__name__, exception_report(error), extra=dict(code.fields))


def task_body(attempt: _core.CoreAttempt) -> AppCode:
    """The task body of `attempt`, with its run and its attempt number when the core gives a run. Pure."""
    text = f'the body of the task {attempt.task_name!r}'
    if attempt.task_run_id is None:
        return AppCode(text)
    run = TaskRunId(uuid.UUID(attempt.task_run_id)).to_text()
    if attempt.attempt is None:
        return AppCode(f'{text} (task run {run})', {'task_run_id': run})
    fields = {'task_run_id': run, 'attempt': attempt.attempt}
    return AppCode(f'{text} (task run {run}, attempt {attempt.attempt})', fields)


def durable_body(name: str, context: _core.CoreDurableContext) -> AppCode:
    """The body of the durable function `name`, with its run. Pure."""
    run = WorkflowRunId(uuid.UUID(context.workflow_run_id)).to_text()
    return AppCode(f'the body of the durable function {name!r} (workflow run {run})', {'workflow_run_id': run})
