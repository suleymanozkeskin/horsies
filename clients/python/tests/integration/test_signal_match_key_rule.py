"""The declaration of a signal says whether its sends and waits give a match key: each place that sends or waits refuses
the other form with the code of its cause, and nothing is written."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import psycopg
import pytest
from psycopg.rows import TupleRow

import perennial

import perennial.sets
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)
MISSING = perennial.InvalidCallCode.SIGNAL_MATCH_KEY_MISSING
NOT_TAKEN = perennial.InvalidCallCode.SIGNAL_MATCH_KEY_NOT_TAKEN


@perennial.signal('rule_plain', buffer_limit=8)
@dataclass(frozen=True)
class Plain(perennial.Signal):
    n: int


@perennial.signal('rule_keyed', buffer_limit=8, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Keyed(perennial.Signal):
    n: int


@perennial.durable_function(
    'rule_target',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    signals=(Plain, Keyed),
)
async def target(ctx: perennial.AsyncWorkflowContext, key: str) -> perennial.WorkflowResult[str]:
    """Takes one keyed and one plain signal, in this order."""
    match await ctx.wait(Keyed.arrival(match_key=key), until=timedelta(minutes=30)):
        case perennial.SignalReceived(payload=Keyed(n=keyed)):
            pass
        case perennial.TimeReached():
            return perennial.Ok('no keyed signal')
    match await ctx.wait(Plain.arrival(), until=timedelta(minutes=30)):
        case perennial.SignalReceived(payload=Plain(n=plain)):
            return perennial.Ok(f'{keyed} {plain}')
        case perennial.TimeReached():
            return perennial.Ok('no plain signal')


type _Transaction = perennial.AsyncCallerTransaction[psycopg.AsyncConnection[TupleRow]]


def _refusal(outcome: perennial.sets.AnyOutcome) -> tuple[perennial.InvalidCallCode, str | None]:
    """The code and the field of a call that was refused as invalid."""
    match outcome:
        case (
            perennial.NotSignaled(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=field))
            | perennial.NotSignaledOrStarted(reason=perennial.InvalidCall(code=perennial.InvalidCallCode() as code, field=field))
        ):
            return code, field
        case _:
            raise AssertionError(f'the call was not refused as invalid: {outcome!r}')


async def _open_target(runtime: perennial.TestRuntime, key: str) -> perennial.DurableRunRef[str, str, Never]:
    started = await runtime.app.start(target, key)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    return started.run


async def test_the_app_refuses_a_signal_of_the_wrong_form_and_the_run_takes_the_right_ones(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target,)), db_url)
    async with runtime:
        app = runtime.app
        run = await _open_target(runtime, 'o-1')
        assert _refusal(await app.signal(run, Keyed(n=1))) == (MISSING, 'match_key')
        assert _refusal(await app.signal(run, Keyed(n=1), dedup_key='d')) == (MISSING, 'match_key')
        assert _refusal(await app.signal(run, Plain(n=1), match_key='o-1')) == (NOT_TAKEN, 'match_key')
        key = perennial.Once('rule', keep=HOUR)
        assert _refusal(await app.signal_or_start(target, 'o-2', Keyed(n=1), key=key, dedup_key='a')) == (MISSING, 'match_key')
        assert _refusal(
            await app.signal_or_start(target, 'o-2', Plain(n=1), key=key, match_key='o-2', dedup_key='b')
        ) == (NOT_TAKEN, 'match_key')

        assert isinstance(await app.signal(run, Plain(n=2)), perennial.Signaled)
        assert isinstance(await app.signal(run, Keyed(n=1), match_key='o-1'), perennial.Signaled)
        await run_idle(runtime)
        ended = await app.wait(run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed('1 2'), 'a refused signal is not in the buffer'


async def test_a_caller_transaction_refuses_a_signal_of_the_wrong_form(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target,)), db_url)
    async with runtime:
        run = await _open_target(runtime, 'o-1')
        key = perennial.Once('rule', keep=HOUR)
        calls: list[tuple[Callable[[_Transaction], Awaitable[perennial.sets.AnyOutcome]], perennial.InvalidCallCode]] = [
            (lambda tx: tx.after_commit.signal(run, Keyed(n=1)), MISSING),
            (lambda tx: tx.after_commit.signal(run, Plain(n=1), match_key='o-1'), NOT_TAKEN),
            (lambda tx: tx.after_commit.signal_or_start(target, 'o-2', Keyed(n=1), key=key), MISSING),
            (lambda tx: tx.after_commit.signal_or_start(target, 'o-2', Plain(n=1), key=key, match_key='o-2'), NOT_TAKEN),
        ]
        for call, code in calls:
            async with await psycopg.AsyncConnection.connect(db_url) as conn, conn.transaction(force_rollback=True):
                assert _refusal(await call(runtime.app.transaction(conn))) == (code, 'match_key')


@dataclass(frozen=True)
class Ask:
    call: str
    run: perennial.WorkflowRunId


@perennial.durable_function(
    'rule_sender', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK, other_targets=(target,)
)
async def sender(ctx: perennial.AsyncWorkflowContext, ask: Ask) -> perennial.WorkflowResult[str]:
    run = target.ref(ask.run)
    key = perennial.Once('rule', keep=HOUR)
    match ask.call:
        case 'signal keyed':
            answer: perennial.sets.AnyOutcome = await ctx.signal(run, Keyed(n=1))
        case 'signal plain':
            answer = await ctx.signal(run, Plain(n=1), match_key='o-1')
        case 'signal_or_start keyed':
            answer = await ctx.signal_or_start(target, 'o-2', Keyed(n=1), key=key)
        case _:
            answer = await ctx.signal_or_start(target, 'o-2', Plain(n=1), key=key, match_key='o-2')
    return perennial.Ok(_refusal(answer)[0].value)


@pytest.mark.parametrize(
    ('call', 'code'),
    [
        ('signal keyed', MISSING),
        ('signal plain', NOT_TAKEN),
        ('signal_or_start keyed', MISSING),
        ('signal_or_start plain', NOT_TAKEN),
    ],
)
async def test_a_durable_body_gets_the_refusal_of_a_signal_of_the_wrong_form(
    db_url: str, call: str, code: perennial.InvalidCallCode
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(target, sender)), db_url)
    async with runtime:
        run = await _open_target(runtime, 'o-1')
        started = await runtime.app.start(sender, Ask(call=call, run=run.id))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed(code.value)


@perennial.durable_function(
    'rule_waiter',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    signals=(Plain, Keyed),
)
async def waiter(ctx: perennial.AsyncWorkflowContext, call: str) -> perennial.WorkflowResult[str]:
    """Makes one wait whose signal member has the wrong form."""
    match call:
        case 'wait_first keyed':
            answer: object = await ctx.wait(Keyed.arrival(), until=MINUTE)
        case 'wait_first plain':
            answer = await ctx.wait(Plain.arrival(match_key='o-1'), until=MINUTE)
        case 'wait_all keyed':
            step = await ctx.start_step(ok_task, Num(n=1))
            answer = await ctx.wait_all(step, on_signal=[Keyed.arrival()], until=MINUTE)
        case _:
            step = await ctx.start_step(ok_task, Num(n=1))
            answer = await ctx.wait_all(step, on_signal=[Plain.arrival(match_key='o-1')], until=MINUTE)
    return perennial.Ok(type(answer).__name__)


@pytest.mark.parametrize(
    ('call', 'code'),
    [('wait_first keyed', MISSING), ('wait_first plain', NOT_TAKEN), ('wait_all keyed', MISSING), ('wait_all plain', NOT_TAKEN)],
)
async def test_a_wait_of_the_wrong_form_quarantines_the_run_with_the_code(
    db_url: str, call: str, code: perennial.InvalidCallCode
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(waiter,)), db_url)
    async with runtime:
        started = await runtime.app.start(waiter, call)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state
    assert code.value in state.quarantine.detail, state


def _graph_that_waits(name: str, signal: type[Plain | Keyed], match_key: str | None) -> perennial.Graph[Num, int]:
    @perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(HOUR),
        retention=WEEK,
        check_inputs=(Num(n=1),),
        signals=(Plain, Keyed),
    )
    def graph(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[int]:
        wait = g.signal_wait('wait', signal, until=MINUTE, match_key=match_key)
        work = g.task('work', ok_task, value, waits_for=perennial.AllOf(wait))
        return g.end(output=work, completes_when=perennial.AllOf(work))

    return graph


@pytest.mark.parametrize(
    ('signal', 'match_key', 'code'),
    [
        (Keyed, None, perennial.CheckProblemCode.SIGNAL_MATCH_KEY_MISSING),
        (Plain, 'o-1', perennial.CheckProblemCode.SIGNAL_MATCH_KEY_NOT_TAKEN),
        (Keyed, '', perennial.CheckProblemCode.SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE),
        (Keyed, 'k' * 256, perennial.CheckProblemCode.SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE),
    ],
)
async def test_the_check_refuses_a_graph_wait_of_the_wrong_form(
    signal: type[Plain | Keyed], match_key: str | None, code: perennial.CheckProblemCode
) -> None:
    graph = _graph_that_waits('rule_graph', signal, match_key)
    answer = perennial.check(perennial.Definitions(tasks=(ok_task,), workflows=(graph,)))
    assert isinstance(answer, perennial.Err), answer
    assert [problem.code for problem in answer.error.problems] == [code]


@pytest.mark.parametrize(('signal', 'match_key'), [(Keyed, 'o-1'), (Keyed, 'k' * 255), (Plain, None)])
async def test_the_check_passes_a_graph_wait_of_the_declared_form(signal: type[Plain | Keyed], match_key: str | None) -> None:
    graph = _graph_that_waits('rule_graph', signal, match_key)
    answer = perennial.check(perennial.Definitions(tasks=(ok_task,), workflows=(graph,)))
    assert isinstance(answer, perennial.Ok), answer
