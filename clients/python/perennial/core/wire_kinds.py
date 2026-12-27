"""Closed wire kind and form readers: an unknown value is a defect, never another client state."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from typing import Literal

from perennial._reasons import PerennialDefect
from perennial._runs import RunForm, TaskRunId, WorkflowRunId


# SAFETY: `kind` is the run kind text that the core wrote; the match takes `task` and `workflow` and refuses any other value with `PerennialDefect`.
def wire_run_id(kind: object, uid: uuid.UUID, subject: str) -> TaskRunId | WorkflowRunId:
    """The run id for a wire run kind (`task` or `workflow`); any other kind is a defect."""
    match kind:
        case 'task':
            return TaskRunId._from_uuid(uid)
        case 'workflow':
            return WorkflowRunId._from_uuid(uid)
        case other:
            raise PerennialDefect(subject, f'core fact broken: the run kind {other!r} is neither task nor workflow')


# SAFETY: `form` is the workflow form text that the core wrote; the match takes `GRAPH` and `DURABLE_FUNCTION` and refuses any other value with `PerennialDefect`.
def wire_run_form(form: object, subject: str) -> Literal[RunForm.GRAPH, RunForm.DURABLE_FUNCTION]:
    """The run form for a wire form text (`GRAPH` or `DURABLE_FUNCTION`); any other text is a defect."""
    match form:
        case 'GRAPH':
            return RunForm.GRAPH
        case 'DURABLE_FUNCTION':
            return RunForm.DURABLE_FUNCTION
        case other:
            raise PerennialDefect(subject, f'core fact broken: the workflow form {other!r} is neither GRAPH nor DURABLE_FUNCTION')
