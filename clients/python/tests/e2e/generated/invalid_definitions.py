# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportUnknownParameterType=false, reportMissingParameterType=false, reportUnusedFunction=false
# pyright: reportPrivateUsage=false
"""Invalid definitions: one defective task, workflow or body added to the valid palette (design 1.7).

Each mutation builds the extra definitions with ONE defect. `with_extra(palette, extra)` adds them to the definitions of the
valid palette, so a refusal is the defect of the extra part alone. The expectation of each comes from the check rule that
names the code (`core/src/check/rules/`) or from the spec (`spec/`), as its docstring says.

An expectation is a `CheckExpectation` of `invalid.py` (the check and create refusals), or one of two more:
`RefusedByException` (the Python client raises instead of giving a problem) and `AcceptedAgainstSpec` (the spec refuses, the
engine accepts: an open defect, a strict expected failure).
"""

import asyncio
import os
import random
import threading
import time
from dataclasses import dataclass
from datetime import timedelta
from zoneinfo import ZoneInfo
from collections.abc import Awaitable
from typing import Callable, Final, cast, final

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    AsyncCallerTransaction,
    AsyncWorkflowContext,
    Attempt,
    BuiltInCode,
    DatabaseStepResult,
    EndHook,
    Execution,
    GraphBuilder,
    GraphEnd,
    Ok,
    Patch,
    PublishedValue,
    Retry,
    RunEndHookInput,
    RunLimit,
    Schedule,
    SchedulePattern,
    Signal,
    TaskResult,
    WhenFull,
    WorkflowResult,
    ignore,
)
from perennial._definitions import code_schedules_of
from tests.e2e.generated.invalid import CheckExpectation, Panics, Passes, Refuses, check_refuses
from tests.e2e.generated.palette import Palette

# --- Expectations that only definitions have -----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RefusedByException:
    """The Python client refuses with an exception, while the definition is built or while `perennial.check` reads it: this
    exception type and a text that holds `message_part` (spec: the value is outside its stated range)."""

    error_type: type[Exception]
    message_part: str


@dataclass(frozen=True, slots=True)
class AcceptedAgainstSpec:
    """The spec refuses the definition with a code of this family and the engine accepts it. `codes`: what a refusal gives."""

    codes: frozenset[str]
    spec: str


DefinitionExpectation = CheckExpectation | RefusedByException | AcceptedAgainstSpec


@dataclass(frozen=True, slots=True)
class Extra:
    """Definitions that one mutation adds to the palette."""

    tasks: tuple[perennial.AnyTask, ...]
    workflows: tuple[perennial.AnyWorkflow, ...]
    schedules: tuple[perennial.Schedule, ...] = ()


@dataclass(frozen=True, slots=True)
class DefinitionMutation:
    name: str
    build: Callable[[], Extra]
    expected: DefinitionExpectation


def with_extra(pal: Palette, extra: Extra) -> perennial.Definitions:
    """The definitions of `pal` and the extra definitions."""
    return perennial.Definitions(
        tasks=(*pal.definitions._tasks, *extra.tasks),
        workflows=(*pal.definitions._workflows, *extra.workflows),
        schedules=perennial.ScheduleSet('invalid', (*code_schedules_of(pal.definitions), *extra.schedules)),
    )


# --- Small definitions to build on ---------------------------------------------------------------------------------------

TASK_TIMEOUT: Final = timedelta(seconds=5)
RETRY_DELAY: Final = timedelta(seconds=1)
WORKFLOW_DEADLINE: Final = timedelta(minutes=5)


@dataclass(frozen=True)
class KeyedInput:
    tenant: str


class InvErrorA(perennial.Error, code='INV_ERR_A'):
    detail: str


class InvErrorB(perennial.Error, code='INV_ERR_B'):
    detail: str


def make_task(name: str, retry: Retry, run_limit: perennial.KeyedRunLimit | None = None) -> perennial.Task[int, int, InvErrorA]:
    """A queued task that returns its input and declares `InvErrorA`."""

    @perennial.task(
        name, execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=retry, run_limit=run_limit
    )
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int, InvErrorA]:
        _ = attempt
        return Ok(value)

    return task


type WorkflowBody = Callable[[AsyncWorkflowContext, int], Awaitable[WorkflowResult[int]]]
"""The body of every durable function that a definition mutation adds: an `int` in, an `int` result."""


def make_workflow(name: str, body: WorkflowBody, version: int = 1, **options) -> perennial.AnyWorkflow:
    """A durable function on the shared seats with the usual deadline; `options` replace the defaults."""
    options.setdefault('deadline', perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    return perennial.durable_function(name, version=version, execution=Execution.SHARED, **options)(body)


async def plain_body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
    _ = ctx
    return Ok(value)


def retry_on(*codes: type[perennial.Error] | BuiltInCode) -> Retry:
    return Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=codes)


def one_task(name: str, retry: Retry) -> Extra:
    return Extra(tasks=(make_task(name, retry),), workflows=())


def one_workflow(workflow: perennial.AnyWorkflow, *tasks: perennial.AnyTask) -> Extra:
    return Extra(tasks=tasks, workflows=(workflow,))


# --- Retry policies ------------------------------------------------------------------------------------------------------


def retry_names_no_code() -> Extra:
    return one_task('inv_task', retry_on())


def retry_names_a_code_twice() -> Extra:
    return one_task('inv_task', retry_on(BuiltInCode.TASK_TIMEOUT, BuiltInCode.TASK_TIMEOUT))


def retry_names_an_error_the_task_does_not_declare() -> Extra:
    return one_task('inv_task', retry_on(InvErrorB))


def retry_names_the_unhandled_maybe_outcome() -> Extra:
    return one_task('inv_task', retry_on(BuiltInCode.UNHANDLED_MAYBE_OUTCOME))


def retry_on_a_crash_without_the_other_loss_codes() -> Extra:
    return one_task('inv_task', retry_on(BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS))


def retry_with_attempts_below_the_range() -> Extra:
    return one_task('inv_task', Retry.fixed(max_attempts=1, delay=RETRY_DELAY, on=(InvErrorA,)))


def retry_with_attempts_above_the_range() -> Extra:
    return one_task('inv_task', Retry.fixed(max_attempts=32_768, delay=RETRY_DELAY, on=(InvErrorA,)))


# --- Names, versions, deadlines ------------------------------------------------------------------------------------------


def task_name_listed_twice() -> Extra:
    return Extra(tasks=(make_task('inv_task', Retry.none()), make_task('inv_task', Retry.none())), workflows=())


def task_name_empty() -> Extra:
    return one_task('', Retry.none())


def task_name_above_the_name_bound() -> Extra:
    return one_task('a' * 256, Retry.none())


def workflow_version_listed_twice() -> Extra:
    return Extra(tasks=(), workflows=(make_workflow('inv_flow', plain_body), make_workflow('inv_flow', plain_body)))


def workflow_version_zero() -> Extra:
    return one_workflow(make_workflow('inv_flow', plain_body, version=0))


def workflow_steps_per_segment_zero() -> Extra:
    return one_workflow(make_workflow('inv_flow', plain_body, max_steps_per_segment=0))


def workflow_deadline_zero() -> Extra:
    return one_workflow(make_workflow('inv_flow', plain_body, deadline=perennial.RunDeadline.after(timedelta(0))))


def workflow_with_a_wait_limit_and_no_deadline() -> Extra:
    limit = RunLimit('inv_limit', initial_max_open=1, when_full=WhenFull.WAIT)
    return one_workflow(make_workflow('inv_flow', plain_body, deadline=perennial.RunDeadline.NO_DEADLINE, run_limit=limit.per_creating_run()))


def workflow_listed_under_two_forms() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph(
        'inv_flow', version=2, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,), other_targets=(task,)
    )
    def as_graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('n', task, value)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(make_workflow('inv_flow', plain_body), as_graph))


# --- Bodies of durable functions -----------------------------------------------------------------------------------------


def body_reads_the_clock() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, time.time())
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_reads_randomness() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, random.random())
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_reads_the_environment() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, os.environ)
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_calls_the_network() -> Extra:
    import socket

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, socket.socket())
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_calls_a_database() -> Extra:
    import sqlite3

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, sqlite3.connect(':memory:'))
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_walks_a_set() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = ctx
        for _item in {1, 2, 3}:
            pass
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_starts_a_thread() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, threading.Thread(target=print))
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_uses_an_async_primitive() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = (ctx, asyncio.gather())
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_swallows_the_suspension() -> Extra:
    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = ctx
        try:
            return Ok(value)
        except BaseException:
            return Ok(0)

    return one_workflow(make_workflow('inv_flow', body))


def body_runs_a_step_of_an_unlisted_task() -> Extra:
    unlisted = make_task('inv_unlisted', Retry.none())

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        ignore(await ctx.run_step(unlisted, value))
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_sends_an_unlisted_task() -> Extra:
    unlisted = make_task('inv_unlisted', Retry.none())

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        ignore(await ctx.send(unlisted, value))
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_asks_a_patch_that_the_version_does_not_declare() -> Extra:
    patch = Patch('inv_patch')

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        if await ctx.patch_applies(patch):
            pass
        return Ok(value)

    return one_workflow(make_workflow('inv_flow', body))


def body_runs_an_inline_step_of_a_limited_task() -> Extra:
    limit = RunLimit('inv_limit', initial_max_open=1, when_full=WhenFull.REFUSE)
    limited = make_task('inv_limited', Retry.none(), limit.per_creating_run())

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        ignore(await ctx.run_inline_step(limited, value))
        return Ok(value)

    return Extra(tasks=(limited,), workflows=(make_workflow('inv_flow', body),))


# --- End hooks and run limits --------------------------------------------------------------------------------------------


def hook_task(name: str) -> perennial.AnyTask:
    @perennial.task(name, execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def hook(attempt: AsyncAttempt, ended: RunEndHookInput[int, int, object]) -> TaskResult[None]:
        _ = (attempt, ended)
        return Ok(None)

    return hook


def nine_end_hooks() -> Extra:
    hook = hook_task('inv_hook')
    workflow = make_workflow('inv_flow', plain_body, end_hooks=tuple(EndHook.task(hook) for _ in range(9)))  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
    return Extra(tasks=(hook,), workflows=(workflow,))


def end_hook_target_not_listed() -> Extra:
    return one_workflow(make_workflow('inv_flow', plain_body, end_hooks=(EndHook.task(hook_task('inv_hook')),)))  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it


def end_hook_input_of_another_type() -> Extra:
    @perennial.task('inv_hook', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def hook(attempt: AsyncAttempt, value: int) -> TaskResult[None]:
        _ = (attempt, value)
        return Ok(None)

    return Extra(tasks=(hook,), workflows=(make_workflow('inv_flow', plain_body, end_hooks=(EndHook.task(hook),)),))


def end_hook_target_is_a_database_step() -> Extra:
    @perennial.database_step_task('inv_step', timeout=TASK_TIMEOUT, retry=Retry.none())
    async def step(tx: AsyncCallerTransaction, ended: RunEndHookInput[int, int, object]) -> DatabaseStepResult[None]:
        _ = (tx, ended)
        return Ok(None)

    workflow = make_workflow('inv_flow', plain_body, end_hooks=(EndHook.task(step),))  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
    return Extra(tasks=(step,), workflows=(workflow,))


def one_limit_with_two_scopes() -> Extra:
    shared = RunLimit('inv_limit', initial_max_open=2, when_full=WhenFull.WAIT)

    @perennial.task(
        'inv_keyed',
        execution=Execution.SHARED,
        timeout=TASK_TIMEOUT,
        retry=Retry.none(),
        run_limit=shared.per_key(field='tenant'),
    )
    async def keyed(attempt: AsyncAttempt, value: KeyedInput) -> TaskResult[int]:
        _ = attempt
        return Ok(1)

    return Extra(tasks=(keyed, make_task('inv_creating', Retry.none(), shared.per_creating_run())), workflows=())


def end_hook_target_with_a_limit_of_a_shared_name() -> Extra:
    """The hook target holds per creating run a limit that another task holds by input field: two declarations of one
    name, one `RUN_LIMIT_NAME_REPEATED` (the hook target's binding is per creating run, not keyed by an input field)."""
    shared = RunLimit('inv_limit', initial_max_open=2, when_full=WhenFull.WAIT)

    @perennial.task(
        'inv_keyed',
        execution=Execution.SHARED,
        timeout=TASK_TIMEOUT,
        retry=Retry.none(),
        run_limit=shared.per_key(field='tenant'),
    )
    async def keyed(attempt: AsyncAttempt, value: KeyedInput) -> TaskResult[int]:
        _ = attempt
        return Ok(1)

    @perennial.task(
        'inv_hook', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none(), run_limit=shared.per_creating_run()
    )
    async def hook(attempt: AsyncAttempt, ended: RunEndHookInput[int, int, object]) -> TaskResult[None]:
        _ = (attempt, ended)
        return Ok(None)

    workflow = make_workflow('inv_flow', plain_body, end_hooks=(EndHook.task(hook),))
    return Extra(tasks=(keyed, hook), workflows=(workflow,))


def end_hook_target_with_a_keyed_limit() -> Extra:
    """The hook target holds a run limit by input field, and no other task holds that limit: a limit of an end hook target
    may not be keyed."""
    keyed_limit = RunLimit('inv_hook_limit', initial_max_open=2, when_full=WhenFull.WAIT)

    @perennial.task(
        'inv_hook',
        execution=Execution.SHARED,
        timeout=TASK_TIMEOUT,
        retry=Retry.none(),
        run_limit=keyed_limit.per_key(field='run'),
    )
    async def hook(attempt: AsyncAttempt, ended: RunEndHookInput[int, int, object]) -> TaskResult[None]:
        _ = (attempt, ended)
        return Ok(None)

    workflow = make_workflow('inv_flow', plain_body, end_hooks=(EndHook.task(hook),))
    return Extra(tasks=(hook,), workflows=(workflow,))


def task_on_a_queue_with_an_empty_name() -> Extra:
    @perennial.task(
        'inv_task',
        execution=Execution.SHARED,
        queue=perennial.Queue('', priority=1),
        cancel_grace=timedelta(seconds=1),
        timeout=TASK_TIMEOUT,
        retry=Retry.none(),
    )
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    return Extra((task,), ())


# --- Declared errors, signals, published values, wire types --------------------------------------------------------------


def error_code_with_a_space() -> Extra:
    class Spaced(perennial.Error, code='inv code'):
        detail: str

    @perennial.task('inv_task', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int, Spaced]:
        _ = attempt
        return Ok(value)

    return Extra(tasks=(task,), workflows=())


def error_code_of_a_built_in_code() -> Extra:
    class Reserved(perennial.Error, code='TASK_TIMEOUT'):
        detail: str

    @perennial.task('inv_task', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int, Reserved]:
        _ = attempt
        return Ok(value)

    return Extra(tasks=(task,), workflows=())


def final_declared_error() -> Extra:
    @final
    class Closed(perennial.Error, code='INV_CLOSED'):
        detail: str

    @perennial.task('inv_task', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int, Closed]:
        _ = attempt
        return Ok(value)

    return Extra(tasks=(task,), workflows=())


def error_with_a_field_named_code() -> Extra:
    class Numbered(perennial.Error, code='INV_NUMBERED'):
        code: int  # type: ignore[misc]  # SAFETY: the mutation is this data field with the name of the fact that tells the code

    @perennial.task('inv_task', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def task(attempt: AsyncAttempt, value: int) -> TaskResult[int, Numbered]:
        _ = attempt
        return Ok(value)

    return Extra(tasks=(task,), workflows=())


def input_type_that_cannot_cross_the_wire() -> Extra:
    class NotWire:
        pass

    @perennial.task('inv_task', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none())
    async def task(attempt: AsyncAttempt, value: NotWire) -> TaskResult[int]:
        _ = (attempt, value)
        return Ok(1)

    return Extra(tasks=(task,), workflows=())


def blocking_shared_task_with_a_cancel_grace() -> Extra:
    @perennial.task(
        'inv_task', execution=Execution.SHARED, cancel_grace=timedelta(seconds=1), timeout=TASK_TIMEOUT, retry=Retry.none()
    )
    def task(attempt: Attempt, value: int) -> TaskResult[int]:
        _ = (attempt, value)
        return Ok(1)

    return Extra(tasks=(task,), workflows=())


def signal_of_one_name_listed_twice() -> Extra:
    @perennial.signal('inv.signal', buffer_limit=2)
    @dataclass(frozen=True)
    class Note(Signal):
        count: int

    return one_workflow(make_workflow('inv_flow', plain_body, signals=(Note, Note)))


def signals_of_one_name_with_two_buffer_limits() -> Extra:
    @perennial.signal('inv.signal', buffer_limit=2)
    @dataclass(frozen=True)
    class Small(Signal):
        count: int

    @perennial.signal('inv.signal', buffer_limit=3)
    @dataclass(frozen=True)
    class Large(Signal):
        count: int

    return one_workflow(make_workflow('inv_flow', plain_body, signals=(Small, Large)))


def signals_of_one_name_with_two_match_key_rules() -> Extra:
    @perennial.signal('inv.signal', buffer_limit=2)
    @dataclass(frozen=True)
    class Plain(Signal):
        count: int

    @perennial.signal('inv.signal', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
    @dataclass(frozen=True)
    class Keyed(Signal):
        count: int

    return one_workflow(make_workflow('inv_flow', plain_body, signals=(Plain, Keyed)))


def signal_of_the_reserved_end_request_name() -> Extra:
    @perennial.signal('perennial.end_request', buffer_limit=2)
    @dataclass(frozen=True)
    class Reserved(Signal):
        count: int

    return one_workflow(make_workflow('inv_flow', plain_body, signals=(Reserved,)))


def published_value_named_twice() -> Extra:
    first = PublishedValue('inv_value', int)
    second = PublishedValue('inv_value', int)
    return one_workflow(make_workflow('inv_flow', plain_body, published=(first, second)))


# --- Graph builders that the Python client reads -------------------------------------------------------------------------


def graph_waits_for_a_signal_it_does_not_declare() -> Extra:
    @perennial.signal('inv.signal', buffer_limit=2)
    @dataclass(frozen=True)
    class Note(Signal):
        count: int

    task = make_task('inv_task', Retry.none())

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        wait = g.signal_wait('w', Note, until=timedelta(minutes=1))
        node = g.task('n', task, value, waits_for=AllOf(wait))
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_waits_with_a_match_key(rule: perennial.MatchKey, match_key: str | None) -> Extra:
    """A graph whose signal wait gives `match_key` for a signal that declares `rule`."""
    task = make_task('inv_task', Retry.none())

    @perennial.signal('inv_note', buffer_limit=1, match_key=rule)
    @dataclass(frozen=True)
    class Note(Signal):
        text: str

    @perennial.graph(
        'inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,), signals=(Note,)
    )
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        wait = g.signal_wait('w', Note, until=timedelta(minutes=1), match_key=match_key)
        node = g.task('n', task, value, waits_for=AllOf(wait))
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_waits_without_its_match_key() -> Extra:
    return graph_waits_with_a_match_key(perennial.MatchKey.REQUIRED, None)


def graph_waits_with_a_match_key_that_the_signal_does_not_take() -> Extra:
    return graph_waits_with_a_match_key(perennial.MatchKey.NOT_TAKEN, 'k')


def graph_names_an_unlisted_task() -> Extra:
    unlisted = make_task('inv_unlisted', Retry.none())

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('n', unlisted, value)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(), workflows=(graph,))


def graph_picks_a_task_outside_its_candidates() -> Extra:
    task = make_task('inv_task', Retry.none())
    other = make_task('inv_other', Retry.none())

    @perennial.graph(
        'inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,), other_targets=(task,)
    )
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        picked = task
        node = g.task('n', picked, value, among=(other,))
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task, other), workflows=(graph,))


def graph_picks_a_task_beside_its_other_targets() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph(
        'inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,), other_targets=(task,)
    )
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        picked = task
        node = g.task('n', picked, value)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_publishes_a_value_it_does_not_declare() -> Extra:
    task = make_task('inv_task', Retry.none())
    published = PublishedValue('inv_value', int)

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('n', task, value, publish_as=published)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_sleeps_longer_than_its_deadline() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph(
        'inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=1)), check_inputs=(1,), other_targets=(task,)
    )
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        nap = g.sleep('s', timedelta(minutes=2))
        node = g.task('n', task, value, waits_for=AllOf(nap))
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_that_starts_itself_without_waiting() -> Extra:
    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        again = g.child('again', graph, value)
        return g.end(output=again, completes_when=AllOf(again))

    return Extra(tasks=(), workflows=(graph,))


def graph_reads_a_value_in_a_condition() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('n', task, value)
        if node.value():
            pass
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_reads_the_clock() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        _ = time.time()
        node = g.task('n', task, value)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(graph,))


def graph_waits_for_a_node_of_another_builder() -> Extra:
    task = make_task('inv_task', Retry.none())
    donated: list[object] = []

    @perennial.graph('inv_donor', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def donor(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('n', task, value)
        donated.append(node)
        return g.end(output=node, completes_when=AllOf(node))

    @perennial.graph('inv_thief', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def thief(g: GraphBuilder, value: int) -> GraphEnd[int]:
        node = g.task('m', task, value, waits_for=AllOf(donated[0]))  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
        return g.end(output=node, completes_when=AllOf(node))

    return Extra(tasks=(task,), workflows=(donor, thief))


# --- Schedules, inline steps, check inputs, findings ---------------------------------------------------------------------


def make_schedule(name: str, target: perennial.AnyTask, value: object) -> Schedule:  # SAFETY: the target and the value of the schedule are of any type on purpose: the check must refuse a schedule whose input does not fit its target
    return Schedule(  # pyright: ignore[reportCallIssue]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
        name,
        target=target,  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
        input=value,
        pattern=SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )


def schedule_name_listed_twice() -> Extra:
    task = make_task('inv_task', Retry.none())
    return Extra((task,), (), (make_schedule('inv_schedule', task, 1), make_schedule('inv_schedule', task, 1)))


def schedule_of_a_database_step() -> Extra:
    @perennial.database_step_task('inv_step', timeout=TASK_TIMEOUT, retry=Retry.none())
    async def step(tx: AsyncCallerTransaction, value: int) -> DatabaseStepResult[None]:
        _ = (tx, value)
        return Ok(None)

    return Extra((step,), (), (make_schedule('inv_schedule', step, 1),))


def schedule_input_of_another_type() -> Extra:
    task = make_task('inv_task', Retry.none())
    return Extra((task,), (), (make_schedule('inv_schedule', task, 'text'),))


def inline_step_of_an_isolated_task() -> Extra:
    @perennial.task(
        'inv_isolated', execution=Execution.ISOLATED, cancel_grace=timedelta(seconds=1), timeout=TASK_TIMEOUT, retry=Retry.none()
    )
    async def isolated(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        ignore(await ctx.run_inline_step(isolated, value))
        return Ok(value)

    return Extra((isolated,), (make_workflow('inv_flow', body),))


def inline_step_of_a_task_that_publishes() -> Extra:
    published = PublishedValue('inv_value', int)

    @perennial.task('inv_publisher', execution=Execution.SHARED, timeout=TASK_TIMEOUT, retry=Retry.none(), published=(published,))
    async def publisher(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        ignore(await ctx.run_inline_step(publisher, value))
        return Ok(value)

    return Extra((publisher,), (make_workflow('inv_flow', body, published=(published,)),))


def graph_check_input_that_does_not_encode() -> Extra:
    class NotJson:
        pass

    task = make_task('inv_task', Retry.none())

    @perennial.graph(  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
        'inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1, NotJson()), other_targets=(task,)
    )
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:  # pyright: ignore[reportArgumentType]  # SAFETY: the definition is invalid on purpose: the test gives it to the check, which must refuse it
        node = g.task('n', task, value)
        return g.end(output=node, completes_when=AllOf(node))

    return Extra((task,), (graph,))


def body_discards_an_outcome() -> Extra:
    task = make_task('inv_task', Retry.none())

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = await ctx.run_step(task, value)
        return Ok(value)

    return Extra((task,), (make_workflow('inv_flow', body),))


def body_picks_a_task_beside_its_other_targets() -> Extra:
    task = make_task('inv_task', Retry.none())

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        picked = task
        perennial.ignore(await ctx.run_step(picked, value))
        return Ok(value)

    flow = perennial.durable_function(
        'inv_flow', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(task,)
    )(body)
    return Extra((task,), (flow,))


def body_gives_its_context_to_code_that_is_not_read() -> Extra:
    task = make_task('inv_task', Retry.none())

    async def run_it(ctx: AsyncWorkflowContext, value: int) -> None:
        ignore(await ctx.run_step(task, value))

    helpers = {'run': run_it}

    async def body(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        await helpers['run'](ctx, value)
        return Ok(value)

    return Extra((task,), (make_workflow('inv_flow', body, other_targets=(task,)),))


def body_leaves_a_stop_request_unread() -> Extra:
    @perennial.task(
        'inv_task', execution=Execution.ISOLATED, timeout=TASK_TIMEOUT, on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY
    )
    def task(attempt: perennial.Attempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    return Extra((task,), ())


def graph_cleans_up_behind_a_node_that_must_complete() -> Extra:
    task = make_task('inv_task', Retry.none())

    @perennial.graph('inv_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(1,))
    def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
        work = g.task('work', task, value)
        cleanup = g.task('cleanup', task, value, waits_for=AllOf(work.ended()))
        return g.end(output=work, completes_when=AllOf(work, cleanup))

    return Extra((task,), (graph,))


def body_without_a_source() -> Extra:
    namespace: dict[str, object] = {'Ok': Ok}  # SAFETY: the namespace of a generated program text: names of different kinds that `exec` reads
    exec('async def body(ctx, value):\n    return Ok(value)\n', namespace)  # noqa: S102
    # SAFETY: the exec above defines `body` as an async function of (ctx, value) that returns Ok(value).
    body = cast('WorkflowBody', namespace['body'])
    body.__annotations__ = {'ctx': AsyncWorkflowContext, 'value': int, 'return': WorkflowResult[int]}  # pyright: ignore[reportFunctionMemberAccess]  # SAFETY: `__annotations__` of a function is set on purpose: the test builds a body whose annotations the decorator must read
    return Extra((), (make_workflow('inv_flow', body),))


# --- The table -----------------------------------------------------------------------------------------------------------


def _m(name: str, build: Callable[[], Extra], expected: DefinitionExpectation) -> DefinitionMutation:
    return DefinitionMutation(name, build, expected)


def _retry_and_name_mutations() -> tuple[DefinitionMutation, ...]:
    return (
        _m('retry_names_no_code', retry_names_no_code, check_refuses('RETRY_POLICY_HAS_NO_CODES')),
        _m('retry_names_a_code_twice', retry_names_a_code_twice, check_refuses('RETRY_CODE_NAMED_TWICE')),
        _m(
            'retry_names_an_error_the_task_does_not_declare',
            retry_names_an_error_the_task_does_not_declare,
            check_refuses('RETRY_CODE_NOT_DECLARED_BY_TASK'),
        ),
        _m(
            'retry_names_the_unhandled_maybe_outcome',
            retry_names_the_unhandled_maybe_outcome,
            check_refuses('RETRY_ON_UNHANDLED_MAYBE_OUTCOME'),
        ),
        _m(
            'retry_on_a_crash_without_the_other_loss_codes',
            retry_on_a_crash_without_the_other_loss_codes,
            check_refuses('CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES'),
        ),
        # `Retry.fixed` `max_attempts` is 2 to 32,767 (`spec/capability-table.md` DEF-7).
        _m('retry_with_attempts_below_the_range', retry_with_attempts_below_the_range, check_refuses('VALUE_OUT_OF_BOUND')),
        _m('retry_with_attempts_above_the_range', retry_with_attempts_above_the_range, check_refuses('VALUE_OUT_OF_BOUND')),
        _m('task_name_listed_twice', task_name_listed_twice, check_refuses('TASK_NAME_REPEATED')),
        _m('task_name_empty', task_name_empty, check_refuses('NAME_INVALID')),
        _m('task_name_above_the_name_bound', task_name_above_the_name_bound, check_refuses('NAME_INVALID')),
        _m('workflow_version_listed_twice', workflow_version_listed_twice, check_refuses('WORKFLOW_VERSION_LISTED_TWICE')),
        _m('workflow_version_zero', workflow_version_zero, check_refuses('VALUE_OUT_OF_BOUND')),
        _m('workflow_steps_per_segment_zero', workflow_steps_per_segment_zero, check_refuses('VALUE_OUT_OF_BOUND')),
        _m('workflow_deadline_zero', workflow_deadline_zero, check_refuses('DURATION_NOT_ABOVE_ZERO')),
        _m(
            'workflow_with_a_wait_limit_and_no_deadline',
            workflow_with_a_wait_limit_and_no_deadline,
            check_refuses('LIMITED_WORKFLOW_WITHOUT_DEADLINE'),
        ),
        _m(
            'workflow_listed_under_two_forms',
            workflow_listed_under_two_forms,
            check_refuses('WORKFLOW_FORM_MISMATCH'),
        ),
    )


def _body_mutations() -> tuple[DefinitionMutation, ...]:
    return (
        _m('body_reads_the_clock', body_reads_the_clock, check_refuses('DURABLE_BODY_READS_CLOCK')),
        _m('body_reads_randomness', body_reads_randomness, check_refuses('DURABLE_BODY_READS_RANDOMNESS')),
        _m('body_reads_the_environment', body_reads_the_environment, check_refuses('DURABLE_BODY_READS_ENVIRONMENT')),
        _m('body_calls_the_network', body_calls_the_network, check_refuses('DURABLE_BODY_CALLS_NETWORK')),
        _m('body_calls_a_database', body_calls_a_database, check_refuses('DURABLE_BODY_CALLS_DATABASE')),
        _m('body_walks_a_set', body_walks_a_set, check_refuses('DURABLE_BODY_UNORDERED_ITERATION')),
        _m('body_starts_a_thread', body_starts_a_thread, check_refuses('DURABLE_BODY_CONCURRENCY_PRIMITIVE')),
        _m('body_uses_an_async_primitive', body_uses_an_async_primitive, check_refuses('DURABLE_BODY_CONCURRENCY_PRIMITIVE')),
        _m('body_swallows_the_suspension', body_swallows_the_suspension, check_refuses('DURABLE_BODY_SWALLOWS_SUSPEND')),
        _m('body_runs_a_step_of_an_unlisted_task', body_runs_a_step_of_an_unlisted_task, check_refuses('STEP_CALL_NOT_IN_DEFINITIONS')),
        _m('body_sends_an_unlisted_task', body_sends_an_unlisted_task, check_refuses('SENT_RUN_NOT_IN_DEFINITIONS')),
        _m(
            'body_asks_a_patch_that_the_version_does_not_declare',
            body_asks_a_patch_that_the_version_does_not_declare,
            check_refuses('PATCH_NOT_DECLARED'),
        ),
        _m(
            'body_runs_an_inline_step_of_a_limited_task',
            body_runs_an_inline_step_of_a_limited_task,
            check_refuses('INLINE_STEP_OF_LIMITED_TASK'),
        ),
    )


def _option_mutations() -> tuple[DefinitionMutation, ...]:
    return (
        _m('nine_end_hooks', nine_end_hooks, check_refuses('END_HOOK_COUNT_ABOVE_MAXIMUM')),
        _m('end_hook_target_not_listed', end_hook_target_not_listed, check_refuses('DEFINITION_REFERENCED_NOT_LISTED')),
        _m('end_hook_input_of_another_type', end_hook_input_of_another_type, check_refuses('END_HOOK_INPUT_TYPE_MISMATCH')),
        _m('end_hook_target_is_a_database_step', end_hook_target_is_a_database_step, check_refuses('END_HOOK_TARGET_NOT_QUEUED_TASK')),
        _m('one_limit_with_two_scopes', one_limit_with_two_scopes, check_refuses('RUN_LIMIT_NAME_REPEATED')),
        _m(
            'end_hook_target_with_a_limit_of_a_shared_name',
            end_hook_target_with_a_limit_of_a_shared_name,
            check_refuses('RUN_LIMIT_NAME_REPEATED'),
        ),
        _m(
            'end_hook_target_with_a_keyed_limit',
            end_hook_target_with_a_keyed_limit,
            check_refuses('RUN_LIMIT_KEY_ON_END_HOOK_TARGET'),
        ),
        _m('task_on_a_queue_with_an_empty_name', task_on_a_queue_with_an_empty_name, check_refuses('NAME_INVALID')),
        _m('error_code_with_a_space', error_code_with_a_space, check_refuses('ERROR_CODE_TEXT_INVALID')),
        _m('error_code_of_a_built_in_code', error_code_of_a_built_in_code, check_refuses('ERROR_CODE_RESERVED')),
        _m('final_declared_error', final_declared_error, check_refuses('DECLARED_ERROR_IS_FINAL')),
        _m('error_with_a_field_named_code', error_with_a_field_named_code, check_refuses('ERROR_DATA_MEMBER_RESERVED')),
        _m('input_type_that_cannot_cross_the_wire', input_type_that_cannot_cross_the_wire, check_refuses('TYPE_CANNOT_CROSS_WIRE')),
        _m(
            'blocking_shared_task_with_a_cancel_grace',
            blocking_shared_task_with_a_cancel_grace,
            check_refuses('CANCEL_GRACE_ON_BLOCKING_SHARED_TASK'),
        ),
        _m('signal_of_one_name_listed_twice', signal_of_one_name_listed_twice, check_refuses('SIGNAL_NAME_REPEATED')),
        _m(
            'signals_of_one_name_with_two_buffer_limits',
            signals_of_one_name_with_two_buffer_limits,
            check_refuses('SIGNAL_BUFFER_LIMIT_CONFLICT', 'SIGNAL_NAME_REPEATED'),
        ),
        _m(
            'signals_of_one_name_with_two_match_key_rules',
            signals_of_one_name_with_two_match_key_rules,
            check_refuses('SIGNAL_MATCH_KEY_RULE_CONFLICT', 'SIGNAL_NAME_REPEATED'),
        ),
        _m(
            'signal_of_the_reserved_end_request_name',
            signal_of_the_reserved_end_request_name,
            check_refuses('SIGNAL_NAME_RESERVED'),
        ),
        _m('published_value_named_twice', published_value_named_twice, check_refuses('PUBLISHED_VALUE_NAME_REPEATED')),
    )


def _schedule_and_finding_mutations() -> tuple[DefinitionMutation, ...]:
    return (
        _m('schedule_name_listed_twice', schedule_name_listed_twice, check_refuses('SCHEDULE_NAME_REPEATED')),
        _m('schedule_of_a_database_step', schedule_of_a_database_step, check_refuses('SCHEDULE_TARGET_NOT_QUEUED_TASK')),
        _m('schedule_input_of_another_type', schedule_input_of_another_type, check_refuses('SCHEDULE_INPUT_DOES_NOT_FIT')),
        _m('inline_step_of_an_isolated_task', inline_step_of_an_isolated_task, check_refuses('INLINE_STEP_ISOLATION_REFUSED')),
        _m(
            'inline_step_of_a_task_that_publishes',
            inline_step_of_a_task_that_publishes,
            check_refuses('INLINE_STEP_TASK_PUBLISHES_VALUE'),
        ),
        _m(
            'graph_check_input_that_does_not_encode',
            graph_check_input_that_does_not_encode,
            check_refuses('GRAPH_CHECK_INPUT_DOES_NOT_ENCODE'),
        ),
        _m('body_discards_an_outcome', body_discards_an_outcome, Passes(frozenset({'OUTCOME_DISCARDED_WITHOUT_IGNORE'}))),
        _m(
            'body_picks_a_task_beside_its_other_targets',
            body_picks_a_task_beside_its_other_targets,
            check_refuses('WAIT_TARGETS_NOT_DECLARED'),
        ),
        _m(
            'graph_picks_a_task_beside_its_other_targets',
            graph_picks_a_task_beside_its_other_targets,
            check_refuses('WAIT_TARGETS_NOT_DECLARED'),
        ),
        _m(
            'graph_picks_a_task_outside_its_candidates',
            graph_picks_a_task_outside_its_candidates,
            check_refuses('NODE_DEFINITION_NOT_IN_CANDIDATES'),
        ),
        _m('graph_names_an_unlisted_task', graph_names_an_unlisted_task, check_refuses('NODE_DEFINITION_NOT_IN_DEFINITIONS')),
        _m('graph_waits_without_its_match_key', graph_waits_without_its_match_key, check_refuses('SIGNAL_MATCH_KEY_MISSING')),
        _m(
            'graph_waits_with_a_match_key_that_the_signal_does_not_take',
            graph_waits_with_a_match_key_that_the_signal_does_not_take,
            check_refuses('SIGNAL_MATCH_KEY_NOT_TAKEN'),
        ),
        _m(
            'body_gives_its_context_to_code_that_is_not_read',
            body_gives_its_context_to_code_that_is_not_read,
            Passes(frozenset({'WAIT_TARGET_NOT_NAMED'})),
        ),
        _m('body_leaves_a_stop_request_unread', body_leaves_a_stop_request_unread, Passes(frozenset({'STOP_REQUEST_NOT_READ'}))),
        _m(
            'body_without_a_source',
            body_without_a_source,
            check_refuses('BODY_SOURCE_NOT_AVAILABLE', 'WAIT_TARGETS_NOT_DECLARED'),
        ),
    )


def _graph_builder_mutations() -> tuple[DefinitionMutation, ...]:
    return (
        _m(
            'graph_cleans_up_behind_a_node_that_must_complete',
            graph_cleans_up_behind_a_node_that_must_complete,
            check_refuses('ENDED_NODE_REQUIRED_BY_END_JOIN'),
        ),
        _m(
            'graph_waits_for_a_signal_it_does_not_declare',
            graph_waits_for_a_signal_it_does_not_declare,
            check_refuses('SIGNAL_NOT_DECLARED'),
        ),
        _m(
            'graph_publishes_a_value_it_does_not_declare',
            graph_publishes_a_value_it_does_not_declare,
            check_refuses('PUBLISHED_VALUE_NOT_DECLARED'),
        ),
        _m('graph_sleeps_longer_than_its_deadline', graph_sleeps_longer_than_its_deadline, check_refuses('SLEEP_LONGER_THAN_DEADLINE')),
        _m(
            'graph_that_starts_itself_without_waiting',
            graph_that_starts_itself_without_waiting,
            check_refuses('GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR'),
        ),
        _m('graph_reads_a_value_in_a_condition', graph_reads_a_value_in_a_condition, check_refuses('NODE_VALUE_USED_OUTSIDE_INPUT')),
        _m('graph_reads_the_clock', graph_reads_the_clock, check_refuses('GRAPH_BUILDER_READS_CLOCK')),
        _m('graph_waits_for_a_node_of_another_builder', graph_waits_for_a_node_of_another_builder, check_refuses('NODE_OF_ANOTHER_BUILDER')),
    )


DEFINITION_MUTATIONS: Final[tuple[DefinitionMutation, ...]] = (
    *_retry_and_name_mutations(),
    *_body_mutations(),
    *_option_mutations(),
    *_graph_builder_mutations(),
    *_schedule_and_finding_mutations(),
)

assert all(isinstance(m.expected, (Refuses, Panics, Passes, RefusedByException, AcceptedAgainstSpec)) for m in DEFINITION_MUTATIONS)
