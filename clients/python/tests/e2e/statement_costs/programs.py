# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The measured programs: each durable function repeats one kind of call `count` times.

The cost of one unit is the difference between a run with many units and a run with few, divided by the difference of
the units: the start and the end of the run drop out. `app` is the worker app.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests import environment

DEADLINE: Final = timedelta(minutes=30)
BODY_TIMEOUT: Final = timedelta(seconds=30)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
SEATS: Final = 8
SEGMENT_STEPS: Final = 10_000
"""The most steps that a segment may hold: above the steps of the longest measured run, so one segment holds them all."""


@dataclass(frozen=True)
class Units:
    count: int


@dataclass(frozen=True)
class Answer:
    number: int


@horsies.signal('cost_ping', buffer_limit=1_000)
@dataclass(frozen=True)
class Ping(horsies.Signal[Answer]):
    number: int


@horsies.task('cost_echo', execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT, retry=horsies.Retry.none())
async def echo(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@horsies.database_step_task('cost_database_step', timeout=BODY_TIMEOUT, retry=horsies.Retry.none())
async def one_statement(tx: horsies.AsyncCallerTransaction, value: int) -> horsies.TaskResult[int]:
    await tx.connection.execute('SELECT $1::int', (value,))
    return horsies.Ok(value)


def _durable(name: str, **options: Any) -> Any:  # SAFETY: the decorator keeps the type of each function it gets
    return horsies.durable_function(
        name, version=1, execution=horsies.Execution.SHARED, deadline=DEADLINE, max_steps_per_segment=SEGMENT_STEPS, **options
    )


@_durable('cost_nothing')
async def nothing(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value.count)


@_durable('cost_queued_steps')
async def queued_steps(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_step(echo, number), horsies.Completed)
    return horsies.Ok(value.count)


@_durable('cost_inline_steps')
async def inline_steps(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_inline_step(echo, number), horsies.Completed)
    return horsies.Ok(value.count)


@_durable('cost_database_steps')
async def database_steps(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_database_step(one_statement, number), horsies.Completed)
    return horsies.Ok(value.count)


@_durable('cost_records')
async def records(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for number in range(value.count):
        horsies.ignore(await ctx.record(lambda number=number: number))
    return horsies.Ok(value.count)


@_durable('cost_sends')
async def sends(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for number in range(value.count):
        horsies.ignore(await ctx.send(echo, number))
    return horsies.Ok(value.count)


@_durable('cost_fan_out')
async def fan_out(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    pending = [await ctx.start_step(echo, number) for number in range(value.count)]
    horsies.ignore(await ctx.wait_all_list(pending))
    return horsies.Ok(value.count)


@_durable('cost_children')
async def children(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for _ in range(value.count):
        assert isinstance(await ctx.run_child(nothing, Units(count=0)), horsies.Completed)
    return horsies.Ok(value.count)


@_durable('cost_sleeps')
async def sleeps(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for _ in range(value.count):
        await ctx.sleep(timedelta(seconds=1))
    return horsies.Ok(value.count)


@_durable('cost_signals', signals=(Ping,))
async def signals(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    for _ in range(value.count):
        match await ctx.wait_first(Ping.arrival(), until=SIGNAL_WINDOW):
            case horsies.First(horsies.SignalReceived() as received):
                await ctx.reply(received, Answer(number=received.payload.number))
            case horsies.TimeReached():
                raise AssertionError('no signal came within the window')
    return horsies.Ok(value.count)


@horsies.graph(
    'cost_chain', version=1, execution=horsies.Execution.SHARED, deadline=DEADLINE, check_inputs=(Units(count=2),)
)
def chain(g: horsies.GraphBuilder, value: Units) -> horsies.GraphEnd[int]:
    """`count` task nodes, each waiting for the one before."""
    last = g.task('n0', echo, 0)
    for number in range(1, value.count):
        last = g.task(f'n{number}', echo, number, waits_for=horsies.AllOf(last))
    return g.end(output=last, completes_when=horsies.AllOf(last))


@horsies.graph(
    'cost_wide', version=1, execution=horsies.Execution.SHARED, deadline=DEADLINE, check_inputs=(Units(count=2),)
)
def wide(g: horsies.GraphBuilder, value: Units) -> horsies.GraphEnd[int]:
    """`count` task nodes at once, and the end that waits for all of them."""
    nodes = [g.task(f'n{number}', echo, number) for number in range(value.count)]
    return g.end(output=nodes[0], completes_when=horsies.AllOf(*nodes))


DEFINITIONS: Final = horsies.Definitions(
    tasks=(echo, one_statement),
    workflows=(
        nothing, queued_steps, inline_steps, database_steps, records, sends, fan_out, children, sleeps, signals,
        chain, wide,
    ),
)


def _app() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'cost',
        isolated=horsies.IsolatedProcesses(count=1),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=5)),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app`: made at its first use, because only a worker process has a database in its environment."""
    if name == 'app':
        return _app()
    raise AttributeError(name)
