"""The measured programs: each durable function repeats one kind of call `count` times.

The cost of one unit is the difference between a run with many units and a run with few, divided by the difference of
the units: the start and the end of the run drop out. `app` is the worker app.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from zoneinfo import ZoneInfo

import perennial
from tests import environment
from tests.e2e.scenarios.programs.common import LOSS_CODES, mixed_worker

DEADLINE: Final = timedelta(minutes=30)
BODY_TIMEOUT: Final = timedelta(seconds=30)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
SEATS: Final = 8
STEP_SPACING_SECONDS: Final = 1.3
"""Above the longest time between two looks of the feed sequencer (1 s), and no multiple of it: the looks do not keep
time with the steps."""
STOPPED_STEP_SECONDS: Final = 20.0
"""Far above the time to a stop: a stopped step never ends by itself."""
SEGMENT_STEPS: Final = 10_000
"""The most steps that a segment may hold: above the steps of the longest measured run, so one segment holds them all."""


RETRY_A_LOSS: Final = perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=LOSS_CODES)


@dataclass(frozen=True)
class Units:
    count: int


@dataclass(frozen=True)
class Answer:
    number: int


@perennial.signal('cost_ping', buffer_limit=1_000)
@dataclass(frozen=True)
class Ping(perennial.Signal[Answer]):
    number: int


@perennial.task('cost_echo', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=perennial.Retry.none())
async def echo(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task('cost_slow', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=RETRY_A_LOSS)
async def slow(attempt: perennial.AsyncAttempt, value: float) -> perennial.TaskResult[int]:
    """Sleeps `value` seconds on its first attempt; the retry after a loss ends at once."""
    if attempt.number == 1:
        await asyncio.sleep(value)
    return perennial.Ok(attempt.number)


@perennial.database_step_task('cost_database_step', timeout=BODY_TIMEOUT, retry=perennial.Retry.none())
async def one_statement(tx: perennial.AsyncCallerTransaction, value: int) -> perennial.DatabaseStepResult[int]:
    await tx.connection.execute('SELECT $1::int', (value,))
    return perennial.Ok(value)


@perennial.durable_function(
    'cost_nothing', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def nothing(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_after_the_end', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def after_the_end(
    ctx: perennial.AsyncWorkflowContext, value: perennial.RunEndHookInput[Units, int, Any]
) -> perennial.WorkflowResult[int]:
    _ = ctx, value
    return perennial.Ok(0)


@perennial.durable_function(
    'cost_hooked', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS, end_hooks=(perennial.EndHook.workflow(after_the_end),),
)
async def hooked(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    """As `nothing`, and its end starts one run more."""
    _ = ctx
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_queued_steps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def queued_steps(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_step(echo, number), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_inline_steps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def inline_steps(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_inline_step(echo, number), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_database_steps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def database_steps(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        assert isinstance(await ctx.run_database_step(one_statement, number), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_records', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def records(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        perennial.ignore(await ctx.record(lambda number=number: number))
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_spaced_steps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def spaced_steps(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    """Ends `count` inline steps in its child process, each after a body of `STEP_SPACING_SECONDS`."""
    for _ in range(value.count):
        assert isinstance(await ctx.run_inline_step(slow, STEP_SPACING_SECONDS), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_sends', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def sends(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        perennial.ignore(await ctx.send(echo, number))
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_fan_out', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def fan_out(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    pending = [await ctx.start_step(echo, number) for number in range(value.count)]
    ended = await ctx.wait_all_list(pending)
    assert all(isinstance(one, perennial.Completed) for one in ended), ended
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_stops', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def stops(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for _ in range(value.count):
        pending = await ctx.start_step(slow, STOPPED_STEP_SECONDS)
        await ctx.stop_steps(pending)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_first_waits', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def first_waits(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for number in range(value.count):
        pending = await ctx.start_step(echo, number)
        assert isinstance(await ctx.wait(pending, until=SIGNAL_WINDOW), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_children', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def children(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for _ in range(value.count):
        assert isinstance(await ctx.run_child(nothing, Units(count=0)), perennial.Completed)
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_sleeps', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS,
)
async def sleeps(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for _ in range(value.count):
        await ctx.sleep(timedelta(seconds=1))
    return perennial.Ok(value.count)


@perennial.durable_function(
    'cost_signals', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE),
    max_steps_per_segment=SEGMENT_STEPS, signals=(Ping,),
)
async def signals(ctx: perennial.AsyncWorkflowContext, value: Units) -> perennial.WorkflowResult[int]:
    for _ in range(value.count):
        match await ctx.wait(Ping.arrival(), until=SIGNAL_WINDOW):
            case perennial.SignalReceived() as received:
                await ctx.reply(received, Answer(number=received.payload.number))
            case perennial.TimeReached():
                raise AssertionError('no signal came within the window')
    return perennial.Ok(value.count)


@perennial.graph(
    'cost_chain', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE), check_inputs=(Units(count=2),)
)
def chain(g: perennial.GraphBuilder, value: Units) -> perennial.GraphEnd[int]:
    """`count` task nodes, each waiting for the one before."""
    last = g.task('n0', echo, 0)
    for number in range(1, value.count):
        last = g.task(f'n{number}', echo, number, waits_for=perennial.AllOf(last))
    return g.end(output=last, completes_when=perennial.AllOf(last))


@perennial.graph(
    'cost_wide', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(DEADLINE), check_inputs=(Units(count=2),)
)
def wide(g: perennial.GraphBuilder, value: Units) -> perennial.GraphEnd[int]:
    """`count` task nodes at once, and the end that waits for all of them."""
    nodes = [g.task(f'n{number}', echo, number) for number in range(value.count)]
    return g.end(output=nodes[0], completes_when=perennial.AllOf(*nodes))


TASKS: Final = (echo, one_statement, slow)
WORKFLOWS: Final = (
    nothing, after_the_end, hooked, queued_steps, inline_steps, database_steps, records, spaced_steps, sends, fan_out, children,
    sleeps, signals, chain, wide, stops, first_waits,
)
DEFINITIONS: Final = perennial.Definitions(tasks=TASKS, workflows=WORKFLOWS)
FIRE_EVERY: Final = timedelta(seconds=2)
SCHEDULED_DEFINITIONS: Final = perennial.Definitions(
    tasks=TASKS, workflows=WORKFLOWS,
    schedules=perennial.ScheduleSet('test', (
        perennial.Schedule(
            'cost_fire', nothing, Units(count=0), pattern=perennial.SchedulePattern.interval(FIRE_EVERY),
            timezone=ZoneInfo('UTC'), catch_up=1,
        ),
    )),
)
OUTBOX_DATABASE: Final = 'cost_app'
OUTBOX_URL_VARIABLE: Final = 'COST_APP_DATABASE_URL'


def outbox_database(url: str) -> perennial.AppDatabase:
    return perennial.AppDatabase(OUTBOX_DATABASE, url=url, relay_wake=perennial.RelayWake.listen_on_database_url())


def shared_worker_app(definitions: perennial.Definitions, **options: Any) -> perennial.AsyncPerennial:  # SAFETY: options of `create`
    worker = perennial.Worker(
        'cost',
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=5)),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _created(definitions, worker, **options)


def _created(definitions: perennial.Definitions, worker: perennial.Worker, **options: Any) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions, database=perennial.Database(url=environment.app_database_url()), worker=worker, **options
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def _outbox_app() -> perennial.AsyncPerennial:
    app_database = outbox_database(environment.required_variable(OUTBOX_URL_VARIABLE))
    return shared_worker_app(DEFINITIONS, app_databases=(app_database,))


# SAFETY: the keys are the attribute names of this module that a worker locator can name
_APPS: Final[dict[str, Callable[[], perennial.AsyncPerennial]]] = {
    'app': lambda: shared_worker_app(DEFINITIONS),
    'app_scheduled': lambda: shared_worker_app(SCHEDULED_DEFINITIONS, scheduler=perennial.Scheduler()),
    'app_outbox': _outbox_app,
    'app_short_life': lambda: _created(DEFINITIONS, mixed_worker('cost', isolated=1, shared_seats=SEATS)),
}


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """The worker apps, made at their first use: only a worker process has a database in its environment. `app`;
    `app_scheduled`, which fires a schedule; `app_outbox`, which relays the outbox of one app database."""
    if name not in _APPS:
        raise AttributeError(name)
    return _APPS[name]()
