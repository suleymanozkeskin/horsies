# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The measured programs: each durable function repeats one kind of call `count` times.

The cost of one unit is the difference between a run with many units and a run with few, divided by the difference of
the units: the start and the end of the run drop out. `app` is the worker app.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from zoneinfo import ZoneInfo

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


@_durable('cost_after_the_end')
async def after_the_end(
    ctx: horsies.AsyncWorkflowContext, value: horsies.RunEndHookInput[Units, int, Any]
) -> horsies.WorkflowResult[int]:
    _ = ctx, value
    return horsies.Ok(0)


@_durable('cost_hooked', end_hooks=(horsies.EndHook.workflow(after_the_end),))
async def hooked(ctx: horsies.AsyncWorkflowContext, value: Units) -> horsies.WorkflowResult[int]:
    """As `nothing`, and its end starts one run more."""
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


TASKS: Final = (echo, one_statement)
WORKFLOWS: Final = (
    nothing, after_the_end, hooked, queued_steps, inline_steps, database_steps, records, sends, fan_out, children,
    sleeps, signals, chain, wide,
)
DEFINITIONS: Final = horsies.Definitions(tasks=TASKS, workflows=WORKFLOWS)
FIRE_EVERY: Final = timedelta(seconds=2)
SCHEDULED_DEFINITIONS: Final = horsies.Definitions(
    tasks=TASKS, workflows=WORKFLOWS,
    schedules=(
        horsies.Schedule(
            'cost_fire', nothing, Units(count=0), pattern=horsies.SchedulePattern.interval(FIRE_EVERY),
            timezone=ZoneInfo('UTC'), catch_up=1,
        ),
    ),
)
OUTBOX_DATABASE: Final = 'cost_app'
OUTBOX_URL_VARIABLE: Final = 'COST_APP_DATABASE_URL'


def outbox_database(url: str) -> horsies.AppDatabase:
    return horsies.AppDatabase(OUTBOX_DATABASE, url=url, relay_wake=horsies.RelayWake.listen_on_database_url())


def _app(definitions: horsies.Definitions, **options: Any) -> horsies.AsyncHorsies:  # SAFETY: options of `create`
    worker = horsies.Worker(
        'cost',
        isolated=horsies.IsolatedProcesses(count=1),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=5)),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        definitions, database=horsies.Database(url=environment.app_database_url()), worker=worker, **options
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """The worker apps, made at their first use: only a worker process has a database in its environment. `app`;
    `app_scheduled`, which fires a schedule; `app_outbox`, which relays the outbox of one app database."""
    if name == 'app':
        return _app(DEFINITIONS)
    if name == 'app_scheduled':
        return _app(SCHEDULED_DEFINITIONS, scheduler=horsies.Scheduler())
    if name == 'app_outbox':
        return _app(DEFINITIONS, app_databases=(outbox_database(environment.required_variable(OUTBOX_URL_VARIABLE)),))
    raise AttributeError(name)
