"""Durable reads and observed facts carry the full public state and the ended facts the core gives (no 1970 instants)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import cast
from datetime import datetime, timedelta, timezone

import pytest

import perennial

_Q = perennial.Queue('fs_main', priority=1)
_Q_WF = perennial.Queue('fs_wf', priority=2)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass
class _Seen:
    """What the workflow body read; each field is `None` until the body has read it."""

    task_state: object | None = None
    workflow_state: object | None = None
    cancel: object | None = None
    ended: object | None = None

    def clear(self) -> None:
        self.task_state = None
        self.workflow_state = None
        self.cancel = None
        self.ended = None


_SEEN = _Seen()


@perennial.task(
    'fs_task',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _fs_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


@perennial.durable_function(
    'fs_child',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _fs_child(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(x)


@perennial.durable_function(
    'fs_reader',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    other_targets=(_fs_task, _fs_child),
)
async def _fs_reader(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    sent = await ctx.send(_fs_task, x, delay=timedelta(hours=2))
    assert isinstance(sent, perennial.Sent), sent
    task_ref = sent.run
    _SEEN.task_state = await ctx.state(task_ref)

    started = await ctx.start(_fs_child, x, delay=timedelta(hours=2))
    assert isinstance(started, perennial.Started), started
    _SEEN.workflow_state = await ctx.state(started.run)

    _SEEN.cancel = await ctx.cancel(task_ref, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='fs')
    ended = await ctx.wait(perennial.ChangeOf.end(task_ref), until=timedelta(minutes=5))
    # A failed outcome is looked at (an `isinstance` check) before the body ends: v10 refuses a body that ends with an unlooked-at failed outcome.
    assert isinstance(ended, perennial.NotCompleted), ended
    _SEEN.ended = ended
    return perennial.Ok(x)


_DEFS = perennial.Definitions(tasks=(_fs_task,), workflows=(_fs_reader, _fs_child))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_state_reads_and_observed_end_carry_the_core_facts(db_url: str) -> None:
    """`ctx.state` answers the full state of another run and `ChangeOf.end` answers the real end instant and cause."""
    _SEEN.clear()
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_fs_reader, 5)
        assert isinstance(started, perennial.Started), started
        res = await rt.run_until_idle(max_items=400)
        assert isinstance(res, perennial.Ok), res
        outcome = await rt.app.state(started.run)
        assert isinstance(outcome, perennial.Found), outcome
        assert isinstance(outcome.value.state, perennial.RunEnded), outcome.value.state

    task_state = _SEEN.task_state
    assert isinstance(task_state, perennial.Found), task_state
    # SAFETY: the body stored the `ctx.state` answer of the task run; it is a `Found` with a `TaskRunFacts`
    task_found = cast('perennial.Found[perennial.TaskRunFacts]', task_state)
    assert task_found.value.task_name == 'fs_task'
    assert task_found.value.queue == perennial.OnQueue('fs_main')
    assert task_found.value.state == perennial.TaskRunOpen(perennial.TaskRunStateCode.WAITING)
    assert task_found.value.sent_at > _EPOCH
    assert task_found.value.due_at > task_found.value.sent_at
    assert isinstance(task_found.value.origin, perennial.SentByRun)

    workflow_state = _SEEN.workflow_state
    assert isinstance(workflow_state, perennial.Found), workflow_state
    # SAFETY: the body stored the `ctx.state` answer of the durable-function run; it is a `Found` with a `WorkflowRunFacts`
    workflow_found = cast('perennial.Found[perennial.WorkflowRunFacts]', workflow_state)
    assert workflow_found.value.workflow_name == 'fs_child'
    assert workflow_found.value.workflow_version == 1
    assert workflow_found.value.started_at > _EPOCH
    assert isinstance(workflow_found.value.origin, perennial.SentByRun)

    ended = _SEEN.ended
    assert isinstance(ended, perennial.NotCompleted), ended
    # SAFETY: the observed end of the stopped child run is `NotCompleted` with a `Cancelled` reason
    ended_not = cast('perennial.NotCompleted[perennial.Cancelled[perennial.CancelCause]]', ended)
    assert isinstance(ended_not.reason, perennial.Cancelled), ended_not
    assert ended_not.reason.ended_at > _EPOCH
    assert ended_not.reason.code is perennial.CancelCause.CANCELLED_BY_RUN
