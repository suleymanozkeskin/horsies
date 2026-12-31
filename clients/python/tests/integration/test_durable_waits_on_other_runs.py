"""A durable body that waits on another run: the end of the run is the end that the app reads, and the token of a change
is a token of the app: it counts the changes between, it reads back from its text, and it names its run."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Final, Literal, Never

import pytest

import perennial

import perennial.sets
from tests.flow_support import FLOW_TASKS, Num, fail_task, ok_task, open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
SHORT = timedelta(seconds=5)
STAGE = perennial.PublishedValue('stage', int)
NOTE = perennial.PublishedValue('note', int)
UNKNOWN = perennial.PublishedValue('unknown', int)
"""A value that no definition of these tests registers."""
BAD_KEY = perennial.Once('bad \ud800 key', keep=HOUR)
"""A key that the client refuses: it is the cheapest failed outcome of a durable call."""


@perennial.signal('changes_go', buffer_limit=8)
@dataclass(frozen=True)
class Go(perennial.Signal):
    n: int


# --- the end of another run


class Declined(perennial.Error, code='CHANGES_DECLINED'):
    why: str
    amount: int


@perennial.durable_function('changes_ends', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK)
async def ends(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[int, Declined]:
    match how:
        case 'declared_error':
            return perennial.Err(Declined(why='no funds', amount=7))
        case 'failed_outcome':
            refused = await ctx.send_keyed(ok_task, Num(n=1), key=BAD_KEY)
            if isinstance(refused, perennial.NotSent):
                return refused
            raise AssertionError(refused)
        case 'completed':
            return perennial.Ok(7)
        case _:
            await ctx.sleep(timedelta(days=1))
            return perennial.Ok(0)


@perennial.graph(
    'changes_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    check_inputs=(Num(n=1),),
)
def failing_graph(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', fail_task, value)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@dataclass(frozen=True)
class WatchedEnd:
    kind: str
    run: perennial.WorkflowRunId


# SAFETY: the answers of the waits have one type per kind of run; the tests compare them with the outcome that the app gives.
ANSWERS: dict[str, Any] = {}


@pytest.fixture(autouse=True)
def no_answers() -> Iterator[None]:
    ANSWERS.clear()
    yield
    ANSWERS.clear()


@perennial.durable_function(
    'changes_end_watcher',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(ends, failing_graph),
)
async def end_watcher(ctx: perennial.AsyncWorkflowContext, watched: WatchedEnd) -> perennial.WorkflowResult[str]:
    member: perennial.WaitAllMember[Any] = (
        perennial.ChangeOf.end(failing_graph.ref(watched.run))
        if watched.kind == 'graph'
        else perennial.ChangeOf.end(ends.ref(watched.run))
    )
    first = await ctx.wait(member, until=HOUR)
    assert not isinstance(first, perennial.TimeReached), first
    perennial.ignore(first)
    every = await ctx.wait_all(member, until=HOUR)
    assert isinstance(every, tuple), every
    perennial.ignore(every[0])
    ANSWERS['wait_first'], ANSWERS['wait_all'] = first, every[0]
    return perennial.Ok('read')


ENDS = perennial.Definitions(tasks=FLOW_TASKS, workflows=(ends, failing_graph, end_watcher))


async def _watch(runtime: perennial.TestRuntime, watched: WatchedEnd) -> None:
    started = await runtime.app.start(end_watcher, watched)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    ended = await runtime.app.wait(started.run, max_wait=SHORT)
    assert ended == perennial.Completed('read')


@pytest.mark.parametrize('how', ['completed', 'declared_error', 'failed_outcome', 'operator_cancel', 'operator_fail'])
async def test_a_durable_wait_on_the_end_of_a_durable_function_gives_the_outcome_that_the_app_reads(
    db_url: str, how: str
) -> None:
    runtime = await open_runtime(ENDS, db_url)
    async with runtime:
        started = await runtime.app.start(ends, how)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        stop = perennial.RunningSteps.STOP_RUNNING_STEPS
        if how == 'operator_cancel':
            done = await runtime.app.cancel(started.run, running_steps=stop, reason='the order is gone')
            assert isinstance(done, perennial.Applied), done
        if how == 'operator_fail':
            done = await runtime.app.fail(started.run, running_steps=stop, reason='the order is broken')
            assert isinstance(done, perennial.Applied), done
        await run_idle(runtime)
        await _watch(runtime, WatchedEnd(kind='durable', run=started.run.id))
        read_by_app = await runtime.app.wait(started.run, max_wait=SHORT)
    assert not isinstance(read_by_app, (perennial.NotRead, perennial.StillOpen)), read_by_app
    assert ANSWERS == {'wait_first': read_by_app, 'wait_all': read_by_app}
    if how == 'declared_error':
        assert read_by_app == Declined(why='no funds', amount=7)


async def test_a_durable_wait_on_the_end_of_a_graph_names_the_nodes_that_did_not_complete(db_url: str) -> None:
    runtime = await open_runtime(ENDS, db_url)
    async with runtime:
        started = await runtime.app.start(failing_graph, Num(n=3))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        await _watch(runtime, WatchedEnd(kind='graph', run=started.run.id))
        read_by_app = await runtime.app.wait(started.run, max_wait=SHORT)
    assert isinstance(read_by_app, perennial.NotCompleted), read_by_app
    assert isinstance(read_by_app.reason, perennial.EndJoinNotMet), read_by_app
    assert (read_by_app.reason.not_completed, read_by_app.reason.total) == (('only',), 1), read_by_app
    assert ANSWERS == {'wait_first': read_by_app, 'wait_all': read_by_app}


# --- the tokens of the changes of another run


async def _wait_for_go(ctx: perennial.AsyncWorkflowContext) -> None:
    match await ctx.wait(Go.arrival(), until=timedelta(minutes=50)):
        case perennial.SignalReceived() | perennial.TimeReached():
            return


@perennial.durable_function(
    'changes_publisher',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    published=(STAGE, NOTE),
    signals=(Go,),
)
async def publisher(ctx: perennial.AsyncWorkflowContext, count: int) -> perennial.WorkflowResult[int]:
    """Publishes 1 to `count` as the stage and as the note, waits for `Go`, and publishes `count` more stages."""
    for number in range(1, count + 1):
        await ctx.publish(STAGE, number)
        await ctx.publish(NOTE, number)
    await _wait_for_go(ctx)
    for number in range(count + 1, 2 * count + 1):
        await ctx.publish(STAGE, number)
    await _wait_for_go(ctx)
    return perennial.Ok(count)


@dataclass(frozen=True)
class WatchChange:
    run: perennial.WorkflowRunId
    fact: str
    after: perennial.ChangeToken | None = None


@dataclass(frozen=True)
class Report:
    """What a wait saw: the token and the count of the changes between, or the code of the reason why it read nothing."""

    token: perennial.ChangeToken | None
    skipped: int
    refusal: str = ''


@perennial.durable_function(
    'changes_watcher',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(publisher,),
)
async def change_watcher(ctx: perennial.AsyncWorkflowContext, watch: WatchChange) -> perennial.WorkflowResult[Report]:
    run = publisher.ref(watch.run)
    if watch.fact == 'state':
        change = await ctx.wait(perennial.ChangeOf.state(run, after=watch.after), until=timedelta(minutes=1))
    else:
        value = {'note': NOTE, 'unknown': UNKNOWN}.get(watch.fact, STAGE)
        change = await ctx.wait(
            perennial.ChangeOf.published(run, value, after=watch.after), until=timedelta(minutes=1)
        )
    if isinstance(change, perennial.TimeReached):
        return perennial.Ok(Report(token=None, skipped=0, refusal='no change came'))
    match change:
        case perennial.Seen(token=token, skipped=skipped):
            return perennial.Ok(Report(token=token, skipped=skipped))
        case perennial.NotRead(reason):
            return perennial.Ok(Report(token=None, skipped=0, refusal=reason.code.value))


TOKENS = perennial.Definitions(tasks=FLOW_TASKS, workflows=(publisher, change_watcher))


async def _start_publisher(runtime: perennial.TestRuntime, *, count: int = 3) -> perennial.DurableRunRef[int, int, Never]:
    started = await runtime.app.start(publisher, count)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    return started.run


async def _report(runtime: perennial.TestRuntime, watch: WatchChange) -> Report:
    started = await runtime.app.start(change_watcher, watch)
    assert isinstance(started, perennial.Started), started
    await run_idle(runtime)
    match await runtime.app.wait(started.run, max_wait=SHORT):
        case perennial.Completed(report):
            return report
        case other:
            pytest.fail(f'the watcher gave no report: {other!r}')


async def test_a_durable_wait_on_a_published_value_counts_the_values_between_two_tokens_as_the_app_does(
    db_url: str,
) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        first_of_app = await runtime.app.wait_published(run, STAGE, max_wait=SHORT)
        assert isinstance(first_of_app, perennial.Seen), first_of_app
        first = await _report(runtime, WatchChange(run=run.id, fact='published'))
        sent = await runtime.app.signal(run, Go(n=1))
        assert isinstance(sent, perennial.Signaled), sent
        await run_idle(runtime)
        next_of_app = await runtime.app.wait_published(run, STAGE, after=first_of_app.token, max_wait=SHORT)
        assert isinstance(next_of_app, perennial.Seen), next_of_app
        after_own_token = await _report(runtime, WatchChange(run=run.id, fact='published', after=first.token))
        after_app_token = await _report(runtime, WatchChange(run=run.id, fact='published', after=first_of_app.token))
    assert first == Report(token=first_of_app.token, skipped=0)
    assert (next_of_app.value, next_of_app.skipped) == (6, 2)
    assert after_own_token == Report(token=next_of_app.token, skipped=2)
    assert after_app_token == after_own_token


async def test_a_durable_wait_on_the_state_of_a_run_counts_the_changes_between_two_tokens_as_the_app_does(
    db_url: str,
) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        first = await _report(runtime, WatchChange(run=run.id, fact='state'))
        paused = await runtime.app.pause(run, reason='a break')
        resumed = await runtime.app.resume(run, reason='the break is over')
        assert isinstance(paused, perennial.Applied) and isinstance(resumed, perennial.Applied), (paused, resumed)
        await run_idle(runtime)
        assert first.token is not None, first
        next_of_app = await runtime.app.wait_change(run, after=first.token, max_wait=SHORT)
        assert isinstance(next_of_app, perennial.Seen), next_of_app
        after_own_token = await _report(runtime, WatchChange(run=run.id, fact='state', after=first.token))
    assert first.skipped == 0
    assert next_of_app.skipped == 1
    assert after_own_token == Report(token=next_of_app.token, skipped=1)


async def test_the_token_of_a_durable_wait_reads_back_from_its_text(db_url: str) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        reports = [await _report(runtime, WatchChange(run=run.id, fact=fact)) for fact in ('state', 'published')]
    for report in reports:
        assert report.token is not None, report
        assert perennial.ChangeToken.parse(report.token.to_text()) == perennial.Ok(report.token)


@pytest.mark.parametrize('fact', ['state', 'published'])
@pytest.mark.parametrize('of', ['another_run', 'the_other_fact'])
async def test_a_durable_wait_answers_a_token_of_another_run_or_of_the_other_fact(
    db_url: str, fact: str, of: str
) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run, another = await _start_publisher(runtime), await _start_publisher(runtime)
        other_fact = 'published' if fact == 'state' else 'state'
        source = WatchChange(run=another.id, fact=fact) if of == 'another_run' else WatchChange(run=run.id, fact=other_fact)
        foreign = await _report(runtime, source)
        report = await _report(runtime, WatchChange(run=run.id, fact=fact, after=foreign.token))
    assert report == Report(token=None, skipped=0, refusal='TOKEN_OF_ANOTHER_RUN')


@pytest.mark.parametrize('of', ['another_run', 'another_value'])
async def test_a_durable_wait_answers_a_token_of_another_run_or_value_when_no_new_value_is_there(
    db_url: str, of: str
) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        foreign = await _report(runtime, WatchChange(run=run.id, fact='published' if of == 'another_run' else 'note'))
        watched = await _start_publisher(runtime, count=0) if of == 'another_run' else run
        report = await _report(runtime, WatchChange(run=watched.id, fact='published', after=foreign.token))
    assert report == Report(token=None, skipped=0, refusal='TOKEN_OF_ANOTHER_RUN')


async def test_a_durable_wait_on_a_value_that_the_definition_does_not_register_answers_so_and_the_run_goes_on(
    db_url: str,
) -> None:
    runtime = await open_runtime(TOKENS, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        report = await _report(runtime, WatchChange(run=run.id, fact='unknown'))
    assert report == Report(token=None, skipped=0, refusal='PUBLISHED_VALUE_NOT_DECLARED')


# --- the longest bound


type _LongBound = Literal['length', 'time']

_LONGEST: Final[dict[_LongBound, timedelta | datetime]] = {
    'length': timedelta.max,
    'time': datetime.max.replace(tzinfo=timezone.utc),
}


@dataclass(frozen=True)
class Patience:
    how: Literal['wait', 'wait_all', 'sleep']
    until: _LongBound


@perennial.durable_function(
    'changes_patient',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(ok_task,),
    signals=(Go,),
)
async def patient(ctx: perennial.AsyncWorkflowContext, patience: Patience) -> perennial.WorkflowResult[str]:
    """Waits with the largest bound of its type: a wait and a sleep have no maximum."""
    longest = _LONGEST[patience.until]
    match patience.how:
        case 'wait':
            answer = await ctx.wait(Go.arrival(), until=longest)
            return perennial.Ok(type(answer).__name__)
        case 'wait_all':
            handle = await ctx.start_step(ok_task, Num(n=1))
            every = await ctx.wait_all(handle, on_signal=[Go.arrival()], until=longest)
            assert isinstance(every, tuple), every
            perennial.ignore(every[0])
            return perennial.Ok(type(every[0]).__name__)
        case 'sleep':
            await ctx.sleep(longest)
            return perennial.Ok('awake')


@pytest.mark.parametrize('until', ['length', 'time'])
@pytest.mark.parametrize(('how', 'expected'), [('wait', 'SignalReceived'), ('wait_all', 'Completed'), ('sleep', None)])
async def test_a_wait_and_a_sleep_of_a_durable_body_take_the_longest_bound(
    db_url: str, how: Literal['wait', 'wait_all', 'sleep'], expected: str | None, until: _LongBound
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(patient,)), db_url)
    async with runtime:
        started = await runtime.app.start(patient, Patience(how, until))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        if how == 'wait':
            sent = await runtime.app.signal(started.run, Go(n=1))
            assert isinstance(sent, perennial.Signaled), sent
            await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        if expected is None:
            assert isinstance(state, perennial.WorkflowRunOpen), state
        else:
            assert await runtime.app.wait(started.run, max_wait=SHORT) == perennial.Completed(expected), state


# --- a run that the body knows by its id alone


@perennial.durable_function(
    'changes_reader_by_id',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(publisher,),
)
async def reader_by_id(ctx: perennial.AsyncWorkflowContext, watch: WatchChange) -> perennial.WorkflowResult[bool]:
    """Whether a ref of the id alone reads the same facts as a ref of the definition."""
    typed, by_id = publisher.ref(watch.run), perennial.DurableRunRef.of_id(watch.run)
    match watch.fact:
        case 'state':
            return perennial.Ok(await ctx.state(by_id) == await ctx.state(typed))
        case 'published':
            return perennial.Ok(await ctx.published(by_id, STAGE) == await ctx.published(typed, STAGE))
        case 'state_change':
            first = await ctx.wait(perennial.ChangeOf.state(by_id), until=HOUR)
            return perennial.Ok(first == await ctx.wait(perennial.ChangeOf.state(typed), until=HOUR))
        case _:
            seen = await ctx.wait(perennial.ChangeOf.published(by_id, STAGE), until=HOUR)
            return perennial.Ok(seen == await ctx.wait(perennial.ChangeOf.published(typed, STAGE), until=HOUR))


BY_ID = perennial.Definitions(tasks=FLOW_TASKS, workflows=(publisher, reader_by_id))

@pytest.mark.parametrize('fact', ['state', 'published', 'state_change', 'published_change'])
async def test_a_durable_body_reads_a_run_by_its_id_alone_as_it_reads_a_run_of_a_known_definition(
    db_url: str, fact: str
) -> None:
    runtime = await open_runtime(BY_ID, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        started = await runtime.app.start(reader_by_id, WatchChange(run=run.id, fact=fact))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        assert not isinstance(state, perennial.WorkflowRunQuarantined), state
        assert await runtime.app.wait(started.run, max_wait=SHORT) == perennial.Completed(True)


# --- a run that the ref names with another definition


@perennial.durable_function(
    'changes_twin', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def twin(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[int]:
    """Has the input and the output of `ends`, so an end of `ends` decodes as an end of this function."""
    _ = ctx
    return perennial.Ok(len(how))


@perennial.durable_function(
    'changes_mixes_up',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(ends, twin),
)
async def mixes_up(ctx: perennial.AsyncWorkflowContext, watch: WatchChange) -> perennial.WorkflowResult[str]:
    """Observes a run of `ends` through a ref of `twin`."""
    run = twin.ref(watch.run)
    match watch.fact:
        case 'read':
            answer: perennial.sets.AnyOutcome = await ctx.state(run)
        case 'state':
            state = await ctx.wait(perennial.ChangeOf.state(run), until=HOUR)
            assert not isinstance(state, perennial.TimeReached), state
            answer = state
        case _:
            end = await ctx.wait(perennial.ChangeOf.end(run), until=HOUR)
            assert not isinstance(end, perennial.TimeReached), end
            answer = end
    match answer:
        case perennial.NotRead(perennial.RunOfAnotherDefinition(found=found)):
            return perennial.Ok(f'a run of {found.name}')
        case _:
            perennial.ignore(answer)
            return perennial.Ok(repr(answer))


@pytest.mark.parametrize('fact', ['read', 'state', 'end'])
async def test_a_durable_body_that_observes_a_run_through_a_ref_of_another_definition_is_told_so(
    db_url: str, fact: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(ends, twin, mixes_up)), db_url)
    async with runtime:
        watched = await runtime.app.start(ends, 'completed')
        assert isinstance(watched, perennial.Started), watched
        await run_idle(runtime)
        by_app = await runtime.app.wait(twin.ref(watched.run.id), max_wait=SHORT)
        started = await runtime.app.start(mixes_up, WatchChange(run=watched.run.id, fact=fact))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        by_body = await runtime.app.wait(started.run, max_wait=SHORT)
    assert isinstance(by_app, perennial.NotRead) and isinstance(by_app.reason, perennial.RunOfAnotherDefinition), by_app
    assert by_body == perennial.Completed('a run of changes_ends')


@perennial.durable_function(
    'changes_commands_the_wrong_run',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
)
async def commands_the_wrong_run(ctx: perennial.AsyncWorkflowContext, watch: WatchChange) -> perennial.WorkflowResult[str]:
    """Commands a run of `publisher` through a ref of `twin`."""
    run = twin.ref(watch.run)
    match watch.fact:
        case 'pause':
            answer: perennial.sets.AnyOutcome = await ctx.pause(run, reason='wrong run')
        case 'cancel':
            answer = await ctx.cancel(
                run, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='wrong run'
            )
        case _:
            answer = await ctx.request_end(run, window=HOUR, reason='wrong run')
    match answer:
        case perennial.NotApplied(perennial.RunOfAnotherDefinition(found=found)):
            return perennial.Ok(f'a run of {found.name}')
        case _:
            perennial.ignore(answer)
            return perennial.Ok(repr(answer))


@pytest.mark.parametrize('command', ['pause', 'cancel', 'request_end'])
async def test_a_command_of_a_durable_body_through_a_ref_of_another_definition_changes_nothing(
    db_url: str, command: str
) -> None:
    definitions = perennial.Definitions(tasks=FLOW_TASKS, workflows=(publisher, twin, commands_the_wrong_run))
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        started = await runtime.app.start(commands_the_wrong_run, WatchChange(run=run.id, fact=command))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        assert await runtime.app.wait(started.run, max_wait=SHORT) == perennial.Completed('a run of changes_publisher')
        state = await run_state_of(runtime, run)
    assert isinstance(state, perennial.WorkflowRunOpen), state


# --- a recorded answer that the deployed code cannot read


@perennial.durable_function(
    'changes_stage_reader',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(publisher,),
)
async def stage_reader(ctx: perennial.AsyncWorkflowContext, watch: WatchChange) -> perennial.WorkflowResult[int]:
    run = publisher.ref(watch.run)
    if watch.fact == 'read':
        match await ctx.published(run, STAGE):
            case perennial.Published(value):
                return perennial.Ok(value)
            case other:
                raise AssertionError(other)
    match await ctx.wait(perennial.ChangeOf.published(run, STAGE), until=HOUR):
        case perennial.Seen(value):
            return perennial.Ok(value)
        case other:
            raise AssertionError(other)


@perennial.durable_function(
    'changes_failure_reader',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(fail_task, ends),
)
async def failure_reader(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[str]:
    match how:
        case 'step':
            perennial.ignore(await ctx.run_step(fail_task, Num(n=1)))
        case 'step_handle':
            handle = await ctx.start_step(fail_task, Num(n=1))
            (ended,) = await ctx.wait_all(handle)
            perennial.ignore(ended)
        case _:
            started = await ctx.start(ends, 'declared_error')
            assert isinstance(started, perennial.Started), started
            end = await ctx.wait(perennial.ChangeOf.end(started.run), until=HOUR)
            assert not isinstance(end, perennial.TimeReached), end
            perennial.ignore(end)
    return perennial.Ok('read')


UNREADABLE = perennial.Definitions(tasks=FLOW_TASKS, workflows=(ends, publisher, stage_reader, failure_reader))


async def _held_then_unblocked[In, T](
    runtime: perennial.TestRuntime, run: perennial.DurableRunRef[In, T, Never], fixed: pytest.MonkeyPatch
) -> tuple[perennial.Quarantine, perennial.sets.DurableWaitOutcome[T, Never]]:
    """The quarantine of the run under the code that cannot read it, and its end after the unblock on the fixed code."""
    await run_idle(runtime)
    state = await run_state_of(runtime, run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    fixed.undo()
    unblocked = await runtime.app.unblock(run, quarantine=state.quarantine.id, reason='the deployed code reads it')
    assert isinstance(unblocked, perennial.Applied), unblocked
    await run_idle(runtime)
    return state.quarantine, await runtime.app.wait(run, max_wait=SHORT)


@pytest.mark.parametrize('fact', ['wait', 'read'])
async def test_a_published_value_that_does_not_fit_its_declared_type_holds_the_run_as_an_unreadable_record(
    db_url: str, fact: str
) -> None:
    runtime = await open_runtime(UNREADABLE, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        with pytest.MonkeyPatch.context() as deployed:
            deployed.setattr(STAGE, '_value_type', str)
            started = await runtime.app.start(stage_reader, WatchChange(run=run.id, fact=fact))
            assert isinstance(started, perennial.Started), started
            quarantine, ended = await _held_then_unblocked(runtime, started.run, deployed)
    assert quarantine.reason is perennial.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert 'the published value of a run does not decode into its declared type' in quarantine.detail, quarantine
    assert ended == perennial.Completed(3)


@pytest.mark.parametrize('how', ['step', 'step_handle', 'other_run'])
async def test_a_recorded_failure_whose_error_code_is_no_longer_declared_holds_the_run_as_an_unreadable_record(
    db_url: str, how: str
) -> None:
    runtime = await open_runtime(UNREADABLE, db_url)
    async with runtime:
        with pytest.MonkeyPatch.context() as deployed:
            deployed.setattr(fail_task, '_error_map', {})
            deployed.setattr(ends, '_error_map', {})
            started = await runtime.app.start(failure_reader, how)
            assert isinstance(started, perennial.Started), started
            quarantine, ended = await _held_then_unblocked(runtime, started.run, deployed)
    assert quarantine.reason is perennial.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert ('CHANGES_DECLINED' if how == 'other_run' else 'FLOW_ERROR') in quarantine.detail, quarantine
    assert ended == perennial.Completed('read')


@pytest.mark.parametrize('form', ['task', 'durable_function'])
async def test_a_read_of_a_run_whose_error_code_is_no_longer_declared_answers_a_reason_that_names_the_code(
    db_url: str, form: str
) -> None:
    runtime = await open_runtime(UNREADABLE, db_url)
    async with runtime:
        run: perennial.AnyRunRef
        if form == 'task':
            sent = await runtime.app.send(fail_task, Num(n=1))
            assert isinstance(sent, perennial.Sent), sent
            run = sent.run
        else:
            started = await runtime.app.start(ends, 'declared_error')
            assert isinstance(started, perennial.Started), started
            run = started.run
        await run_idle(runtime)
        with pytest.MonkeyPatch.context() as deployed:
            deployed.setattr(fail_task, '_error_map', {})
            deployed.setattr(ends, '_error_map', {})
            ended = await runtime.app.wait(run, max_wait=SHORT)
    assert isinstance(ended, perennial.NotRead), ended
    assert isinstance(ended.reason, perennial.DeployError), ended
    assert ended.reason.code is perennial.DeployCode.RUN_ERROR_CODE_UNKNOWN, ended
    assert ('FLOW_ERROR' if form == 'task' else 'CHANGES_DECLINED') in (ended.reason.detail or ''), ended
