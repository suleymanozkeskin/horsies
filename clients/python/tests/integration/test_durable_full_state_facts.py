"""Durable reads and observed facts carry the full public state and the ended facts the core gives (no 1970 instants)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

import horsies

_Q = horsies.Queue('fs_main', priority=1)
_Q_WF = horsies.Queue('fs_wf', priority=2)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_SEEN: dict[str, Any] = {}


@horsies.task(
    'fs_task',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _fs_task(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x)


@horsies.durable_function(
    'fs_child',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _fs_child(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(x)


@horsies.durable_function(
    'fs_reader',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    waits_on=(_fs_task, _fs_child),
)
async def _fs_reader(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    sent = await ctx.send(_fs_task, x, delay=timedelta(hours=2))
    assert isinstance(sent, horsies.Sent), sent
    task_ref = sent.run
    _SEEN['task_state'] = await ctx.state(task_ref)

    started = await ctx.start(_fs_child, x, delay=timedelta(hours=2))
    assert isinstance(started, horsies.Started), started
    _SEEN['workflow_state'] = await ctx.state(started.run)

    _SEEN['cancel'] = await ctx.cancel(task_ref, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='fs')
    ended = await ctx.wait_first(horsies.ChangeOf.end(task_ref), until=timedelta(minutes=5))
    # A failed outcome is looked at (an `isinstance` check) before the body ends: v10 refuses a body that ends with an unlooked-at failed outcome.
    assert isinstance(ended, horsies.First), ended
    assert isinstance(ended.value, horsies.NotCompleted), ended
    _SEEN['ended'] = ended.value
    return horsies.Ok(x)


_DEFS = horsies.Definitions(tasks=(_fs_task,), workflows=(_fs_reader, _fs_child))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_state_reads_and_observed_end_carry_the_core_facts(db_url: str) -> None:
    """`ctx.state` answers the full state of another run and `ChangeOf.end` answers the real end instant and cause."""
    _SEEN.clear()
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_fs_reader, 5)
        assert isinstance(started, horsies.Started), started
        res = await rt.run_until_idle(max_steps=400)
        assert isinstance(res, horsies.Ok), res
        outcome = await rt.app.state(started.run)
        assert isinstance(outcome, horsies.Found), outcome
        assert isinstance(outcome.value.state, horsies.RunEnded), getattr(outcome.value.state, "quarantine").detail

    task_state = _SEEN['task_state']
    assert isinstance(task_state, horsies.Found), task_state
    assert task_state.value.task_name == 'fs_task'
    assert task_state.value.queue == horsies.OnQueue('fs_main')
    assert task_state.value.state == horsies.TaskRunOpen(horsies.TaskRunStateCode.WAITING)
    assert task_state.value.sent_at > _EPOCH
    assert task_state.value.due_at > task_state.value.sent_at
    assert isinstance(task_state.value.origin, horsies.SentByRun)

    workflow_state = _SEEN['workflow_state']
    assert isinstance(workflow_state, horsies.Found), workflow_state
    assert workflow_state.value.workflow_name == 'fs_child'
    assert workflow_state.value.workflow_version == 1
    assert workflow_state.value.started_at > _EPOCH
    assert isinstance(workflow_state.value.origin, horsies.SentByRun)

    ended = _SEEN['ended']
    assert isinstance(ended, horsies.NotCompleted), ended
    assert isinstance(ended.reason, horsies.Cancelled), ended
    assert ended.reason.ended_at > _EPOCH
    assert ended.reason.code is horsies.CancelCause.CANCELLED_BY_RUN
