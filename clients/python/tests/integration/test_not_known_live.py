# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Live TestRuntime test for item 97: a durable body signals an id-only ref (`DurableRunRef.of_id`,
sending `not_known` retention) to a run in another retention class (`Retention.days(30)` vs default 14 days)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle


@horsies.signal('nk_greet', buffer_limit=4)
@dataclass(frozen=True, slots=True)
class GreetPayload(horsies.Signal[str]):
    text: str


@dataclass(frozen=True, slots=True)
class SendInput:
    target_id: str
    text: str


@horsies.durable_function(
    'nk_target',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(30),
    signals=(GreetPayload,),
)
async def _target(ctx: horsies.AsyncWorkflowContext, _: str) -> horsies.WorkflowResult[str]:
    arrived = await ctx.wait_first(GreetPayload.arrival(), until=timedelta(minutes=5))
    assert isinstance(arrived, horsies.First)
    payload = arrived.value.payload
    await ctx.reply(arrived.value, f'ack:{payload.text}')
    return horsies.Ok(payload.text)


@horsies.durable_function(
    'nk_sender_by_id',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(7),
    waits_on=(_target,),
)
async def _sender_by_id(ctx: horsies.AsyncWorkflowContext, inp: SendInput) -> horsies.WorkflowResult[str]:
    parsed = horsies.WorkflowRunId.parse(inp.target_id)
    assert isinstance(parsed, horsies.Ok)
    by_id = horsies.DurableRunRef.of_id(parsed.value)
    assert by_id.workflow_name is horsies.NOT_KNOWN
    assert by_id.workflow_version is horsies.NOT_KNOWN
    signaled = await ctx.signal(by_id, GreetPayload(text=inp.text))
    assert isinstance(signaled, horsies.Signaled), signaled
    reply = await ctx.wait_first(horsies.ChangeOf.reply(signaled.sent), until=timedelta(minutes=5))
    assert isinstance(reply, horsies.First), reply
    assert isinstance(reply.value, horsies.Replied), reply
    return horsies.Ok(reply.value.value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_body_signals_id_only_ref_in_other_retention_class(db_url: str) -> None:
    runtime = await open_runtime(horsies.Definitions(workflows=(_target, _sender_by_id)), db_url)
    async with runtime:
        target = await runtime.app.start(_target, 'go')
        assert isinstance(target, horsies.Started), target
        await run_idle(runtime)
        sender = await runtime.app.start(_sender_by_id, SendInput(target_id=target.run.id.to_text(), text='from-of-id'))
        assert isinstance(sender, horsies.Started), sender
        await run_idle(runtime)
        sender_end = await runtime.app.wait(sender.run, max_wait=timedelta(seconds=30))
        if not isinstance(sender_end, horsies.Completed):
            st = await runtime.app.state(sender.run)
            pytest.fail(f'sender ended {sender_end!r}; state={st!r}')
        target_end = await runtime.app.wait(target.run, max_wait=timedelta(seconds=30))
    assert isinstance(sender_end, horsies.Completed) and sender_end.value == 'ack:from-of-id', sender_end
    assert isinstance(target_end, horsies.Completed) and target_end.value == 'from-of-id', target_end
