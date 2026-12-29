"""Small adapters that let the ported Tier 1 rows drive the redesigned public API.

The redesigned client returns typed outcomes and run refs.  The fault rows keep
their observation dataclasses and report helpers; this module converts the
redesigned outcomes and run refs at that one boundary.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial

from faults.tier1.harness import public_api
from faults.tier1.harness.public_api import (
    AttemptInfo as AttemptInfo,
    TaskDetail as TaskDetail,
    WorkflowRunDetail as WorkflowRunDetail,
    AttemptClaimsCountedInfo as AttemptClaimsCountedInfo,
    AttemptFinalizingMarkedInfo as AttemptFinalizingMarkedInfo,
    AttemptFinalizingNotMarkedInfo as AttemptFinalizingNotMarkedInfo,
    AttemptPhasesCapturedInfo as AttemptPhasesCapturedInfo,
    AttemptRecordedByCancelInfo as AttemptRecordedByCancelInfo,
    AttemptRecordedByRecoveryInfo as AttemptRecordedByRecoveryInfo,
    AttemptRecordedByWorkerInfo as AttemptRecordedByWorkerInfo,
)


@dataclass(frozen=True, slots=True)
class Ok:
    ok_value: Any

    __match_args__ = ('ok_value',)


@dataclass(frozen=True, slots=True)
class Err:
    err_value: Any

    __match_args__ = ('err_value',)


type ReadResult[T, E] = Ok | Err


Succeeded = perennial.Completed


@dataclass(frozen=True, slots=True)
class TaskError:
    code: Any
    message: str = ''
    data: Any = None

    __match_args__ = ('code', 'message', 'data')

    @property
    def error_code(self) -> Any:
        return self.code


Failed = perennial.Err


class ReadDatabaseError:
    pass


class ReadWaitTimeout:
    pass


class ReadOtherError:
    def __init__(self, detail: object) -> None:
        self.detail = detail


def is_ok(value: object) -> bool:
    return isinstance(value, Ok)


def is_err(value: object) -> bool:
    return isinstance(value, Err)


class TaskHandle:
    """Old-style handle view over one redesigned task run ref."""

    def __init__(self, ref: perennial.TaskRunRef[Any, Any, Any]) -> None:
        self.ref = ref
        self.task_id = public_api.db_uuid_of(ref)

    async def get_async(self, *, wait_ms: int) -> Ok | Err:
        from faults.tier1.app import instance

        outcome = await instance.app.wait(
            self.ref,
            max_wait=timedelta(milliseconds=max(1, wait_ms)),
        )
        match outcome:
            case perennial.Completed(value=value):
                return Ok(Succeeded(value))
            case perennial.NotCompleted(reason=reason):
                return Ok(Failed(_task_error_of(reason)))
            case perennial.StillOpen():
                return Err(ReadWaitTimeout())
            case perennial.NotRead(reason=reason):
                if isinstance(reason, perennial.TransientError):
                    return Err(ReadDatabaseError())
                return Err(ReadOtherError(reason))
            case _:
                return Err(ReadOtherError(outcome))

    async def get_result_async(self, *, wait_ms: int = 1_000) -> Ok | Err:
        """Old ``get_result_async`` view over ``app.wait`` for one task ref."""
        return await self.get_async(wait_ms=wait_ms)


class WorkflowHandle:
    """Old-style handle view over one redesigned workflow run ref."""

    def __init__(self, ref: Any) -> None:
        self.ref = ref
        self.workflow_id = public_api.db_uuid_of(ref)

    async def get_async(self, *, wait_ms: int) -> Ok | Err:
        from faults.tier1.app import instance

        outcome = await instance.app.wait(
            self.ref,
            max_wait=timedelta(milliseconds=max(1, wait_ms)),
        )
        match outcome:
            case perennial.Completed(value=value):
                return Ok(Succeeded(value))
            case perennial.NotCompleted(reason=reason):
                return Ok(Failed(_task_error_of(reason)))
            case perennial.StillOpen():
                return Err(ReadWaitTimeout())
            case perennial.NotRead(reason=reason):
                if isinstance(reason, perennial.TransientError):
                    return Err(ReadDatabaseError())
                return Err(ReadOtherError(reason))
            case _:
                return Err(ReadOtherError(outcome))


def _task_error_of(reason: object) -> TaskError:
    code: Any = getattr(reason, 'code', None)
    if hasattr(code, 'value'):
        code = code.value
    if code is None:
        code = str(reason)
    detail = getattr(reason, 'detail', None)
    return TaskError(code=code, message='' if detail is None else str(detail))


def _send_outcome(outcome: object) -> Ok | Err:
    match outcome:
        case perennial.Sent(run=run):
            return Ok(TaskHandle(run))
        case other:
            return Err(other)


async def send_task(task: perennial.Task[Any, Any, Any], **payload: Any) -> Ok | Err:
    from faults.tier1.app import instance

    sent = await instance.app.send(task, payload)
    return _send_outcome(sent)


async def start_graph(graph: Any, payload: object) -> Ok | Err:
    from faults.tier1.app import instance

    started = await instance.app.start(graph, payload)
    match started:
        case perennial.Started(run=run):
            return Ok(WorkflowHandle(run))
        case other:
            return Err(other)
