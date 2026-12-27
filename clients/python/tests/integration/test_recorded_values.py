"""`ctx.record`: the first run of the body and every replay get the same answer, and it is what the record holds."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import horsies

import horsies.sets
from horsies._catalog.defaults import STORED_VALUE_MAXIMUM
from tests.flow_support import open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
OVER_THE_LIMIT = 1024 * 1024 + 1
"""One byte over the size limit of a stored value (1 MiB)."""


TEXT_OF_ONE_MIB = 'x' * (1024 * 1024)
TEXTS_ABOVE_THE_STORED_MAXIMUM = STORED_VALUE_MAXIMUM // (1024 * 1024)
"""A list with this many references to one text: its JSON is above `STORED_VALUE_MAXIMUM` by the quotes and the commas, and the
list itself takes 1 MiB."""


@dataclass(frozen=True)
class Quote:
    amount: int
    parts: tuple[int, ...]


def make_quote() -> Quote:
    return Quote(amount=3, parts=(1, 2))


# SAFETY: the test records values of several types; the answers are only compared.
COMPUTES: dict[str, Callable[[], object]] = {
    'typed': make_quote,
    'untyped': lambda: Quote(amount=3, parts=(1, 2)),
    'plain': lambda: {'amount': 3, 'parts': [1, 2]},
    'over_the_limit': lambda: 'x' * OVER_THE_LIMIT,
    'above_the_stored_maximum': lambda: [TEXT_OF_ONE_MIB] * TEXTS_ABOVE_THE_STORED_MAXIMUM,
}

# SAFETY: the recorded values have several types; the answers are only compared.
ANSWERS: list[horsies.Ok[object] | horsies.Err[horsies.InvalidCall[horsies.sets.RecordedValueInvalid]]] = []


@pytest.fixture(autouse=True)
def no_answers() -> Iterator[None]:
    ANSWERS.clear()
    yield
    ANSWERS.clear()


@horsies.durable_function('records_twice', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK)
async def records_twice(ctx: horsies.AsyncWorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    """Records in its first wake-up, sleeps, and reads the record again in the second one."""
    ANSWERS.append(await ctx.record(COMPUTES[which]))
    await ctx.sleep(timedelta(minutes=1))
    return horsies.Ok('woke up')


@horsies.durable_function(
    'records_twice_blocking', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
def records_twice_blocking(ctx: horsies.WorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    ANSWERS.append(ctx.record(COMPUTES[which]))
    ctx.sleep(timedelta(minutes=1))
    return horsies.Ok('woke up')


def end_the_program() -> str:
    """What a parser of a command line does with an argument that it does not know."""
    raise SystemExit(2)


@horsies.durable_function('takes_an_exit', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK)
async def takes_an_exit(ctx: horsies.AsyncWorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    """Takes the `SystemExit` of its recorded function and goes on."""
    with contextlib.suppress(SystemExit):
        _ = await ctx.record(end_the_program)
    await ctx.sleep(timedelta(minutes=1))
    return horsies.Ok(which)


@horsies.durable_function(
    'takes_an_exit_blocking', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
def takes_an_exit_blocking(ctx: horsies.WorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    with contextlib.suppress(SystemExit):
        _ = ctx.record(end_the_program)
    ctx.sleep(timedelta(minutes=1))
    return horsies.Ok(which)


RECORDS = horsies.Definitions(workflows=(records_twice, records_twice_blocking, takes_an_exit, takes_an_exit_blocking))
BODIES = [records_twice, records_twice_blocking]


async def _answers_of_both_wake_ups(
    db_url: str, body: horsies.DurableFunction[str, str, Never], which: str
) -> tuple[
    # SAFETY: the recorded values have several types; the answers are only compared.
    horsies.Ok[object] | horsies.Err[horsies.InvalidCall[horsies.sets.RecordedValueInvalid]],
    horsies.Ok[object] | horsies.Err[horsies.InvalidCall[horsies.sets.RecordedValueInvalid]],
]:
    runtime = await open_runtime(RECORDS, db_url)
    async with runtime:
        started = await runtime.app.start(body, which)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        moved = await runtime.clock.advance(timedelta(minutes=2))
        assert isinstance(moved, horsies.Ok), moved
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == horsies.Completed('woke up')
    first, replayed = ANSWERS
    return first, replayed


@pytest.mark.parametrize('body', BODIES, ids=['async', 'blocking'])
async def test_a_recorded_value_reads_as_the_return_type_of_its_function_in_every_wake_up(
    db_url: str, body: horsies.DurableFunction[str, str, Never]
) -> None:
    first, replayed = await _answers_of_both_wake_ups(db_url, body, 'typed')
    assert first == horsies.Ok(Quote(amount=3, parts=(1, 2)))
    assert replayed == first


@pytest.mark.parametrize('which', ['untyped', 'plain'])
@pytest.mark.parametrize('body', BODIES, ids=['async', 'blocking'])
async def test_a_recorded_value_of_a_function_with_no_return_type_is_its_plain_json_in_every_wake_up(
    db_url: str, body: horsies.DurableFunction[str, str, Never], which: str
) -> None:
    first, replayed = await _answers_of_both_wake_ups(db_url, body, which)
    assert first == horsies.Ok({'amount': 3, 'parts': [1, 2]})
    assert replayed == first


@pytest.mark.parametrize('which', ['over_the_limit', 'above_the_stored_maximum'])
@pytest.mark.parametrize('body', BODIES, ids=['async', 'blocking'])
async def test_a_recorded_value_over_the_size_limit_is_refused_in_every_wake_up(
    db_url: str, body: horsies.DurableFunction[str, str, Never], which: str
) -> None:
    """The body sleeps after the refusal, so the refused record leaves its run able to go on."""
    first, replayed = await _answers_of_both_wake_ups(db_url, body, which)
    assert isinstance(first, horsies.Err), str(first)[:200]
    assert (first.error.code, first.error.field) == (horsies.InvalidCallCode.VALUE_TOO_LARGE, 'compute'), first
    assert replayed == first


@pytest.mark.parametrize('body', [takes_an_exit, takes_an_exit_blocking], ids=['async', 'blocking'])
async def test_a_recorded_function_that_ends_the_program_holds_the_run_also_when_the_body_takes_the_exit(
    db_url: str, body: horsies.DurableFunction[str, str, Never]
) -> None:
    runtime = await open_runtime(RECORDS, db_url)
    async with runtime:
        started = await runtime.app.start(body, 'went on')
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, horsies.WorkflowRunQuarantined), state
    assert state.quarantine.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, state.quarantine
    assert 'SystemExit' in state.quarantine.detail, state.quarantine


async def test_a_recorded_value_that_does_not_fit_the_return_type_of_its_function_holds_the_run_as_unreadable(
    db_url: str,
) -> None:
    """The function that is deployed now returns another type than the one that made the record."""
    runtime = await open_runtime(RECORDS, db_url)
    async with runtime:
        started = await runtime.app.start(records_twice, 'typed')
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        with pytest.MonkeyPatch.context() as deployed:
            deployed.setitem(make_quote.__annotations__, 'return', int)
            moved = await runtime.clock.advance(timedelta(minutes=2))
            assert isinstance(moved, horsies.Ok), moved
            await run_idle(runtime)
            state = await run_state_of(runtime, started.run)
        assert isinstance(state, horsies.WorkflowRunQuarantined), state
        unblocked = await runtime.app.unblock(started.run, quarantine=state.quarantine.id, reason='the type is back')
        assert isinstance(unblocked, horsies.Applied), unblocked
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert state.quarantine.reason is horsies.QuarantineReason.RECORD_UNREADABLE, state
    assert ended == horsies.Completed('woke up')
