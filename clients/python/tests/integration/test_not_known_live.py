# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Live TestRuntime test for item 97: a durable body signals an id-only ref (`DurableRunRef.of_id`,
sending `not_known` retention) to a run in another retention class (`Retention.days(30)` vs default 14 days)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle


@perennial.signal('nk_greet', buffer_limit=4)
@dataclass(frozen=True, slots=True)
class GreetPayload(perennial.Signal[str]):
    text: str


@dataclass(frozen=True, slots=True)
class SendInput:
    target_id: str
    text: str


@perennial.durable_function(
    'nk_target',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(30),
    signals=(GreetPayload,),
)
async def _target(ctx: perennial.AsyncWorkflowContext, _: str) -> perennial.WorkflowResult[str]:
    arrived = await ctx.wait(GreetPayload.arrival(), until=timedelta(minutes=5))
    assert isinstance(arrived, perennial.SignalReceived)
    payload = arrived.payload
    await ctx.reply(arrived, f'ack:{payload.text}')
    return perennial.Ok(payload.text)


@perennial.durable_function(
    'nk_sender_by_id',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    other_targets=(_target,),
)
async def _sender_by_id(ctx: perennial.AsyncWorkflowContext, inp: SendInput) -> perennial.WorkflowResult[str]:
    parsed = perennial.WorkflowRunId.parse(inp.target_id)
    assert isinstance(parsed, perennial.Ok)
    by_id = perennial.DurableRunRef.of_id(parsed.value)
    assert by_id.workflow_name is perennial.NOT_KNOWN
    assert by_id.workflow_version is perennial.NOT_KNOWN
    signaled = await ctx.signal(by_id, GreetPayload(text=inp.text))
    assert isinstance(signaled, perennial.Signaled), signaled
    reply = await ctx.wait(perennial.ChangeOf.reply(signaled.sent), until=timedelta(minutes=5))
    assert isinstance(reply, perennial.Replied), reply
    return perennial.Ok(reply.value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_body_signals_id_only_ref_in_other_retention_class(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(workflows=(_target, _sender_by_id)), db_url)
    async with runtime:
        target = await runtime.app.start(_target, 'go')
        assert isinstance(target, perennial.Started), target
        await run_idle(runtime)
        sender = await runtime.app.start(_sender_by_id, SendInput(target_id=target.run.id.to_text(), text='from-of-id'))
        assert isinstance(sender, perennial.Started), sender
        await run_idle(runtime)
        sender_end = await runtime.app.wait(sender.run, max_wait=timedelta(seconds=30))
        if not isinstance(sender_end, perennial.Completed):
            st = await runtime.app.state(sender.run)
            pytest.fail(f'sender ended {sender_end!r}; state={st!r}')
        target_end = await runtime.app.wait(target.run, max_wait=timedelta(seconds=30))
    assert isinstance(sender_end, perennial.Completed) and sender_end.value == 'ack:from-of-id', sender_end
    assert isinstance(target_end, perennial.Completed) and target_end.value == 'from-of-id', target_end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rerun_of_id_only_ref_outside_and_inside_caller_transaction(db_url: str) -> None:
    import psycopg

    @perennial.task(
        'nk_echo_task',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(30),
    )
    async def _echo(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(x)

    runtime = await open_runtime(perennial.Definitions(tasks=(_echo,), workflows=(_target,)), db_url)
    async with runtime:
        started_wf = await runtime.app.start(_target, 'go')
        sent_task = await runtime.app.send(_echo, 7)
        assert isinstance(started_wf, perennial.Started) and isinstance(sent_task, perennial.Sent)

        wf_by_id = perennial.DurableRunRef.of_id(started_wf.run.id)
        task_by_id = perennial.TaskRunRef.of_id(sent_task.run.id)

        assert isinstance(
            await runtime.app.cancel(
                wf_by_id, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='end-for-rerun'
            ),
            perennial.Applied,
        )
        assert isinstance(
            await runtime.app.cancel(task_by_id, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='end-for-rerun'),
            perennial.Applied,
        )
        await run_idle(runtime)

        outside_wf = await runtime.app.rerun(wf_by_id, reason='outside-wf')
        outside_task = await runtime.app.rerun(task_by_id, reason='outside-task')
        assert isinstance(outside_wf, perennial.Rerun), outside_wf
        assert isinstance(outside_task, perennial.Rerun), outside_task

        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                tx = runtime.app.transaction(conn)
                tx_wf = await tx.now.rerun(wf_by_id, reason='tx-wf')
                tx_task = await tx.now.rerun(task_by_id, reason='tx-task')
                tx_wf_keyed = await tx.after_commit.rerun_keyed(
                    wf_by_id, key=perennial.Once.forever('nk-py-wf-rerun'), reason='tx-wf-keyed'
                )
                tx_task_keyed = await tx.after_commit.rerun_keyed(
                    task_by_id, key=perennial.Once.forever('nk-py-task-rerun'), reason='tx-task-keyed'
                )
        assert isinstance(tx_wf, perennial.RerunOnCommit), tx_wf
        assert isinstance(tx_task, perennial.RerunOnCommit), tx_task
        assert isinstance(tx_wf_keyed, perennial.RerunHeld), tx_wf_keyed
        assert isinstance(tx_task_keyed, perennial.RerunHeld), tx_task_keyed
