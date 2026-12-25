"""A durable body that waits on another run: the end of the run is the end that the app reads, and the token of a change
is a token of the app: it counts the changes between, it reads back from its text, and it names its run."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Final, Literal, Never

import pytest

import horsies

import horsies.sets
from tests.flow_support import FLOW_TASKS, Num, fail_task, ok_task, open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
SHORT = timedelta(seconds=5)
STAGE = horsies.PublishedValue('stage', int)
NOTE = horsies.PublishedValue('note', int)
UNKNOWN = horsies.PublishedValue('unknown', int)
"""A value that no definition of these tests registers."""
BAD_KEY = horsies.Once('bad \ud800 key', keep=HOUR)
"""A key that the client refuses: it is the cheapest failed outcome of a durable call."""


@horsies.signal('changes_go', buffer_limit=8)
@dataclass(frozen=True)
class Go(horsies.Signal):
    n: int


# --- the end of another run


class Declined(horsies.Error, code='CHANGES_DECLINED'):
    why: str
    amount: int


@horsies.durable_function('changes_ends', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK)
async def ends(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[int, Declined]:
    match how:
        case 'declared_error':
            return horsies.Err(Declined(why='no funds', amount=7))
        case 'failed_outcome':
            refused = await ctx.send_keyed(ok_task, Num(n=1), key=BAD_KEY)
            if isinstance(refused, horsies.NotSent):
                return refused
            raise AssertionError(refused)
        case 'completed':
            return horsies.Ok(7)
        case _:
            await ctx.sleep(timedelta(days=1))
            return horsies.Ok(0)


@horsies.graph(
    'changes_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    check_inputs=(Num(n=1),),
)
def failing_graph(g: horsies.GraphBuilder, value: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', fail_task, value)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@dataclass(frozen=True)
class WatchedEnd:
    kind: str
    run: horsies.WorkflowRunId


# SAFETY: the answers of the waits have one type per kind of run; the tests compare them with the outcome that the app gives.
ANSWERS: dict[str, Any] = {}


@pytest.fixture(autouse=True)
def no_answers() -> Iterator[None]:
    ANSWERS.clear()
    yield
    ANSWERS.clear()


@horsies.durable_function(
    'changes_end_watcher',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(ends, failing_graph),
)
async def end_watcher(ctx: horsies.AsyncWorkflowContext, watched: WatchedEnd) -> horsies.WorkflowResult[str]:
    member: horsies.WaitAllMember[Any] = (
        horsies.ChangeOf.end(failing_graph.ref(watched.run))
        if watched.kind == 'graph'
        else horsies.ChangeOf.end(ends.ref(watched.run))
    )
    first = await ctx.wait_first(member, until=HOUR)
    assert isinstance(first, horsies.First), first
    horsies.ignore(first.value)
    every = await ctx.wait_all(member, until=HOUR)
    assert isinstance(every, tuple), every
    horsies.ignore(every[0])
    ANSWERS['wait_first'], ANSWERS['wait_all'] = first.value, every[0]
    return horsies.Ok('read')


ENDS = horsies.Definitions(tasks=FLOW_TASKS, workflows=(ends, failing_graph, end_watcher))


async def _watch(runtime: horsies.TestRuntime, watched: WatchedEnd) -> None:
    started = await runtime.app.start(end_watcher, watched)
    assert isinstance(started, horsies.Started), started
    await run_idle(runtime)
    ended = await runtime.app.wait(started.run, max_wait=SHORT)
    assert ended == horsies.Completed('read')


@pytest.mark.parametrize('how', ['completed', 'declared_error', 'failed_outcome', 'operator_cancel', 'operator_fail'])
async def test_a_durable_wait_on_the_end_of_a_durable_function_gives_the_outcome_that_the_app_reads(
    db_url: str, how: str
) -> None:
    runtime = await open_runtime(ENDS, db_url)
    async with runtime:
        started = await runtime.app.start(ends, how)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        stop = horsies.RunningSteps.STOP_RUNNING_STEPS
        if how == 'operator_cancel':
            done = await runtime.app.cancel(started.run, running_steps=stop, reason='the order is gone')
            assert isinstance(done, horsies.Applied), done
        if how == 'operator_fail':
            done = await runtime.app.fail(started.run, running_steps=stop, reason='the order is broken')
            assert isinstance(done, horsies.Applied), done
        await run_idle(runtime)
        await _watch(runtime, WatchedEnd(kind='durable', run=started.run.id))
        read_by_app = await runtime.app.wait(started.run, max_wait=SHORT)
    assert not isinstance(read_by_app, (horsies.NotRead, horsies.StillOpen)), read_by_app
    assert ANSWERS == {'wait_first': read_by_app, 'wait_all': read_by_app}
    if how == 'declared_error':
        assert read_by_app == Declined(why='no funds', amount=7)


async def test_a_durable_wait_on_the_end_of_a_graph_names_the_nodes_that_did_not_complete(db_url: str) -> None:
    runtime = await open_runtime(ENDS, db_url)
    async with runtime:
        started = await runtime.app.start(failing_graph, Num(n=3))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        await _watch(runtime, WatchedEnd(kind='graph', run=started.run.id))
        read_by_app = await runtime.app.wait(started.run, max_wait=SHORT)
    assert isinstance(read_by_app, horsies.NotCompleted), read_by_app
    assert isinstance(read_by_app.reason, horsies.EndJoinNotMet), read_by_app
    assert (read_by_app.reason.not_completed, read_by_app.reason.total) == (('only',), 1), read_by_app
    assert ANSWERS == {'wait_first': read_by_app, 'wait_all': read_by_app}


# --- the tokens of the changes of another run


async def _wait_for_go(ctx: horsies.AsyncWorkflowContext) -> None:
    match await ctx.wait_first(Go.arrival(), until=timedelta(minutes=50)):
        case horsies.First() | horsies.TimeReached():
            return


@horsies.durable_function(
    'changes_publisher',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    published=(STAGE, NOTE),
    signals=(Go,),
)
async def publisher(ctx: horsies.AsyncWorkflowContext, count: int) -> horsies.WorkflowResult[int]:
    """Publishes 1 to `count` as the stage and as the note, waits for `Go`, and publishes `count` more stages."""
    for number in range(1, count + 1):
        await ctx.publish(STAGE, number)
        await ctx.publish(NOTE, number)
    await _wait_for_go(ctx)
    for number in range(count + 1, 2 * count + 1):
        await ctx.publish(STAGE, number)
    await _wait_for_go(ctx)
    return horsies.Ok(count)


@dataclass(frozen=True)
class WatchChange:
    run: horsies.WorkflowRunId
    fact: str
    after: horsies.ChangeToken | None = None


@dataclass(frozen=True)
class Report:
    """What a wait saw: the token and the count of the changes between, or the code of the reason why it read nothing."""

    token: horsies.ChangeToken | None
    skipped: int
    refusal: str = ''


@horsies.durable_function(
    'changes_watcher',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(publisher,),
)
async def change_watcher(ctx: horsies.AsyncWorkflowContext, watch: WatchChange) -> horsies.WorkflowResult[Report]:
    run = publisher.ref(watch.run)
    if watch.fact == 'state':
        change = await ctx.wait_first(horsies.ChangeOf.state(run, after=watch.after), until=timedelta(minutes=1))
    else:
        value = {'note': NOTE, 'unknown': UNKNOWN}.get(watch.fact, STAGE)
        change = await ctx.wait_first(
            horsies.ChangeOf.published(run, value, after=watch.after), until=timedelta(minutes=1)
        )
    if isinstance(change, horsies.TimeReached):
        return horsies.Ok(Report(token=None, skipped=0, refusal='no change came'))
    match change.value:
        case horsies.Seen(token=token, skipped=skipped):
            return horsies.Ok(Report(token=token, skipped=skipped))
        case horsies.NotRead(reason):
            return horsies.Ok(Report(token=None, skipped=0, refusal=reason.code.value))


TOKENS = horsies.Definitions(tasks=FLOW_TASKS, workflows=(publisher, change_watcher))


async def _start_publisher(runtime: horsies.TestRuntime, *, count: int = 3) -> horsies.DurableRunRef[int, int, Never]:
    started = await runtime.app.start(publisher, count)
    assert isinstance(started, horsies.Started), started
    await run_idle(runtime)
    return started.run


async def _report(runtime: horsies.TestRuntime, watch: WatchChange) -> Report:
    started = await runtime.app.start(change_watcher, watch)
    assert isinstance(started, horsies.Started), started
    await run_idle(runtime)
    match await runtime.app.wait(started.run, max_wait=SHORT):
        case horsies.Completed(report):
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
        assert isinstance(first_of_app, horsies.Seen), first_of_app
        first = await _report(runtime, WatchChange(run=run.id, fact='published'))
        sent = await runtime.app.signal(run, Go(n=1))
        assert isinstance(sent, horsies.Signaled), sent
        await run_idle(runtime)
        next_of_app = await runtime.app.wait_published(run, STAGE, after=first_of_app.token, max_wait=SHORT)
        assert isinstance(next_of_app, horsies.Seen), next_of_app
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
        assert isinstance(paused, horsies.Applied) and isinstance(resumed, horsies.Applied), (paused, resumed)
        await run_idle(runtime)
        assert first.token is not None, first
        next_of_app = await runtime.app.wait_change(run, after=first.token, max_wait=SHORT)
        assert isinstance(next_of_app, horsies.Seen), next_of_app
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
        assert horsies.ChangeToken.parse(report.token.to_text()) == horsies.Ok(report.token)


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
    how: Literal['wait_first', 'wait_all', 'sleep']
    until: _LongBound


@horsies.durable_function(
    'changes_patient',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(ok_task,),
    signals=(Go,),
)
async def patient(ctx: horsies.AsyncWorkflowContext, patience: Patience) -> horsies.WorkflowResult[str]:
    """Waits with the largest bound of its type: a wait and a sleep have no maximum."""
    longest = _LONGEST[patience.until]
    match patience.how:
        case 'wait_first':
            answer = await ctx.wait_first(Go.arrival(), until=longest)
            return horsies.Ok(type(answer).__name__)
        case 'wait_all':
            handle = await ctx.start_step(ok_task, Num(n=1))
            every = await ctx.wait_all(handle, on_signal=[Go.arrival()], until=longest)
            assert isinstance(every, tuple), every
            horsies.ignore(every[0])
            return horsies.Ok(type(every[0]).__name__)
        case 'sleep':
            await ctx.sleep(longest)
            return horsies.Ok('awake')


@pytest.mark.parametrize('until', ['length', 'time'])
@pytest.mark.parametrize(('how', 'expected'), [('wait_first', 'First'), ('wait_all', 'Completed'), ('sleep', None)])
async def test_a_wait_and_a_sleep_of_a_durable_body_take_the_longest_bound(
    db_url: str, how: Literal['wait_first', 'wait_all', 'sleep'], expected: str | None, until: _LongBound
) -> None:
    runtime = await open_runtime(horsies.Definitions(tasks=FLOW_TASKS, workflows=(patient,)), db_url)
    async with runtime:
        started = await runtime.app.start(patient, Patience(how, until))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        if how == 'wait_first':
            sent = await runtime.app.signal(started.run, Go(n=1))
            assert isinstance(sent, horsies.Signaled), sent
            await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        if expected is None:
            assert isinstance(state, horsies.WorkflowRunOpen), state
        else:
            assert await runtime.app.wait(started.run, max_wait=SHORT) == horsies.Completed(expected), state


# --- a run that the body knows by its id alone


@horsies.durable_function(
    'changes_reader_by_id',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(publisher,),
)
async def reader_by_id(ctx: horsies.AsyncWorkflowContext, watch: WatchChange) -> horsies.WorkflowResult[bool]:
    """Whether a ref of the id alone reads the same facts as a ref of the definition."""
    typed, by_id = publisher.ref(watch.run), horsies.DurableRunRef.of_id(watch.run)
    match watch.fact:
        case 'state':
            return horsies.Ok(await ctx.state(by_id) == await ctx.state(typed))
        case 'published':
            return horsies.Ok(await ctx.published(by_id, STAGE) == await ctx.published(typed, STAGE))
        case 'state_change':
            first = await ctx.wait_first(horsies.ChangeOf.state(by_id), until=HOUR)
            return horsies.Ok(first == await ctx.wait_first(horsies.ChangeOf.state(typed), until=HOUR))
        case _:
            seen = await ctx.wait_first(horsies.ChangeOf.published(by_id, STAGE), until=HOUR)
            return horsies.Ok(seen == await ctx.wait_first(horsies.ChangeOf.published(typed, STAGE), until=HOUR))


BY_ID = horsies.Definitions(tasks=FLOW_TASKS, workflows=(publisher, reader_by_id))

@pytest.mark.parametrize('fact', ['state', 'published', 'state_change', 'published_change'])
async def test_a_durable_body_reads_a_run_by_its_id_alone_as_it_reads_a_run_of_a_known_definition(
    db_url: str, fact: str
) -> None:
    runtime = await open_runtime(BY_ID, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        started = await runtime.app.start(reader_by_id, WatchChange(run=run.id, fact=fact))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        assert not isinstance(state, horsies.WorkflowRunQuarantined), state
        assert await runtime.app.wait(started.run, max_wait=SHORT) == horsies.Completed(True)


# --- a run that the ref names with another definition


@horsies.durable_function(
    'changes_twin', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
async def twin(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[int]:
    """Has the input and the output of `ends`, so an end of `ends` decodes as an end of this function."""
    _ = ctx
    return horsies.Ok(len(how))


@horsies.durable_function(
    'changes_mixes_up',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(ends, twin),
)
async def mixes_up(ctx: horsies.AsyncWorkflowContext, watch: WatchChange) -> horsies.WorkflowResult[str]:
    """Observes a run of `ends` through a ref of `twin`."""
    run = twin.ref(watch.run)
    match watch.fact:
        case 'read':
            answer: horsies.sets.AnyOutcome = await ctx.state(run)
        case 'state':
            state = await ctx.wait_first(horsies.ChangeOf.state(run), until=HOUR)
            assert isinstance(state, horsies.First), state
            answer = state.value
        case _:
            end = await ctx.wait_first(horsies.ChangeOf.end(run), until=HOUR)
            assert isinstance(end, horsies.First), end
            answer = end.value
    match answer:
        case horsies.NotRead(horsies.RunOfAnotherDefinition(found=found)):
            return horsies.Ok(f'a run of {found.name}')
        case _:
            horsies.ignore(answer)
            return horsies.Ok(repr(answer))


@pytest.mark.parametrize('fact', ['read', 'state', 'end'])
async def test_a_durable_body_that_observes_a_run_through_a_ref_of_another_definition_is_told_so(
    db_url: str, fact: str
) -> None:
    runtime = await open_runtime(horsies.Definitions(tasks=FLOW_TASKS, workflows=(ends, twin, mixes_up)), db_url)
    async with runtime:
        watched = await runtime.app.start(ends, 'completed')
        assert isinstance(watched, horsies.Started), watched
        await run_idle(runtime)
        by_app = await runtime.app.wait(twin.ref(watched.run.id), max_wait=SHORT)
        started = await runtime.app.start(mixes_up, WatchChange(run=watched.run.id, fact=fact))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        by_body = await runtime.app.wait(started.run, max_wait=SHORT)
    assert isinstance(by_app, horsies.NotRead) and isinstance(by_app.reason, horsies.RunOfAnotherDefinition), by_app
    assert by_body == horsies.Completed('a run of changes_ends')


@horsies.durable_function(
    'changes_commands_the_wrong_run',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
)
async def commands_the_wrong_run(ctx: horsies.AsyncWorkflowContext, watch: WatchChange) -> horsies.WorkflowResult[str]:
    """Commands a run of `publisher` through a ref of `twin`."""
    run = twin.ref(watch.run)
    match watch.fact:
        case 'pause':
            answer: horsies.sets.AnyOutcome = await ctx.pause(run, reason='wrong run')
        case 'cancel':
            answer = await ctx.cancel(
                run, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='wrong run'
            )
        case _:
            answer = await ctx.request_end(run, window=HOUR, reason='wrong run')
    match answer:
        case horsies.NotApplied(horsies.RunOfAnotherDefinition(found=found)):
            return horsies.Ok(f'a run of {found.name}')
        case _:
            horsies.ignore(answer)
            return horsies.Ok(repr(answer))


@pytest.mark.parametrize('command', ['pause', 'cancel', 'request_end'])
async def test_a_command_of_a_durable_body_through_a_ref_of_another_definition_changes_nothing(
    db_url: str, command: str
) -> None:
    definitions = horsies.Definitions(tasks=FLOW_TASKS, workflows=(publisher, twin, commands_the_wrong_run))
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        run = await _start_publisher(runtime)
        started = await runtime.app.start(commands_the_wrong_run, WatchChange(run=run.id, fact=command))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        assert await runtime.app.wait(started.run, max_wait=SHORT) == horsies.Completed('a run of changes_publisher')
        state = await run_state_of(runtime, run)
    assert isinstance(state, horsies.WorkflowRunOpen), state


# --- a recorded answer that the deployed code cannot read


@horsies.durable_function(
    'changes_stage_reader',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(publisher,),
)
async def stage_reader(ctx: horsies.AsyncWorkflowContext, watch: WatchChange) -> horsies.WorkflowResult[int]:
    run = publisher.ref(watch.run)
    if watch.fact == 'read':
        match await ctx.published(run, STAGE):
            case horsies.Published(value):
                return horsies.Ok(value)
            case other:
                raise AssertionError(other)
    match await ctx.wait_first(horsies.ChangeOf.published(run, STAGE), until=HOUR):
        case horsies.First(horsies.Seen(value)):
            return horsies.Ok(value)
        case other:
            raise AssertionError(other)


@horsies.durable_function(
    'changes_failure_reader',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(fail_task, ends),
)
async def failure_reader(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[str]:
    match how:
        case 'step':
            horsies.ignore(await ctx.run_step(fail_task, Num(n=1)))
        case 'step_handle':
            handle = await ctx.start_step(fail_task, Num(n=1))
            (ended,) = await ctx.wait_all(handle)
            horsies.ignore(ended)
        case _:
            started = await ctx.start(ends, 'declared_error')
            assert isinstance(started, horsies.Started), started
            first = await ctx.wait_first(horsies.ChangeOf.end(started.run), until=HOUR)
            assert isinstance(first, horsies.First), first
            horsies.ignore(first.value)
    return horsies.Ok('read')


UNREADABLE = horsies.Definitions(tasks=FLOW_TASKS, workflows=(ends, publisher, stage_reader, failure_reader))


async def _held_then_unblocked[In, T](
    runtime: horsies.TestRuntime, run: horsies.DurableRunRef[In, T, Never], fixed: pytest.MonkeyPatch
) -> tuple[horsies.Quarantine, horsies.sets.DurableWaitOutcome[T, Never]]:
    """The quarantine of the run under the code that cannot read it, and its end after the unblock on the fixed code."""
    await run_idle(runtime)
    state = await run_state_of(runtime, run)
    assert isinstance(state, horsies.WorkflowRunQuarantined), state
    fixed.undo()
    unblocked = await runtime.app.unblock(run, quarantine=state.quarantine.id, reason='the deployed code reads it')
    assert isinstance(unblocked, horsies.Applied), unblocked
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
            assert isinstance(started, horsies.Started), started
            quarantine, ended = await _held_then_unblocked(runtime, started.run, deployed)
    assert quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert 'the published value of a run does not decode into its declared type' in quarantine.detail, quarantine
    assert ended == horsies.Completed(3)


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
            assert isinstance(started, horsies.Started), started
            quarantine, ended = await _held_then_unblocked(runtime, started.run, deployed)
    assert quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, quarantine
    assert ('CHANGES_DECLINED' if how == 'other_run' else 'FLOW_ERROR') in quarantine.detail, quarantine
    assert ended == horsies.Completed('read')


@pytest.mark.parametrize('form', ['task', 'durable_function'])
async def test_a_read_of_a_run_whose_error_code_is_no_longer_declared_answers_a_reason_that_names_the_code(
    db_url: str, form: str
) -> None:
    runtime = await open_runtime(UNREADABLE, db_url)
    async with runtime:
        run: horsies.AnyRunRef
        if form == 'task':
            sent = await runtime.app.send(fail_task, Num(n=1))
            assert isinstance(sent, horsies.Sent), sent
            run = sent.run
        else:
            started = await runtime.app.start(ends, 'declared_error')
            assert isinstance(started, horsies.Started), started
            run = started.run
        await run_idle(runtime)
        with pytest.MonkeyPatch.context() as deployed:
            deployed.setattr(fail_task, '_error_map', {})
            deployed.setattr(ends, '_error_map', {})
            ended = await runtime.app.wait(run, max_wait=SHORT)
    assert isinstance(ended, horsies.NotRead), ended
    assert isinstance(ended.reason, horsies.DeployError), ended
    assert ended.reason.code is horsies.DeployCode.RUN_ERROR_CODE_UNKNOWN, ended
    assert ('FLOW_ERROR' if form == 'task' else 'CHANGES_DECLINED') in (ended.reason.detail or ''), ended
