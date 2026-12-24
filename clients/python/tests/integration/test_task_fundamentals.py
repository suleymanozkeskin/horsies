# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Task fundamentals on `TestRuntime`: argument and result types, errors, retries, queues, deadlines, run facts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol, cast

import pydantic
import pytest

import horsies

Q_FAST = horsies.Queue('fast', priority=1)
Q_SLOW = horsies.Queue('slow', priority=5)


class DataErr(horsies.Error, code='DATA_ERR'):
    detail_text: str
    extra: dict[str, int]


class _CodedError(Protocol):
    __horsies_error_code__: str


class RetryableErr(horsies.Error, code='RETRYABLE_ERR'):
    attempt: int


class OtherErr(horsies.Error, code='OTHER_ERR'):
    attempt: int


@dataclass(frozen=True)
class Scalars:
    whole: int
    fraction: float
    text: str
    flag: bool
    nothing: None


@dataclass(frozen=True)
class Collections:
    numbers: list[int]
    mapping: dict[str, int]
    pair: tuple[int, str]


class Person(pydantic.BaseModel):
    first: str
    last: str
    age: int


@dataclass(frozen=True)
class Point:
    x: int
    y: int


@dataclass(frozen=True)
class Nested:
    label: str
    points: list[Point]
    index: dict[str, list[int]]


def _task(name: str, *, retry: horsies.Retry, queue: horsies.Queue = horsies.Queue.DEFAULT) -> horsies.TaskDecorator:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retention=horsies.Retention.days(7),
        retry=retry,
        queue=queue,
    )


@_task('fund_scalars', retry=horsies.Retry.none())
async def _scalars(attempt: horsies.AsyncAttempt, value: Scalars) -> horsies.TaskResult[Scalars]:
    _ = attempt
    return horsies.Ok(value)


@_task('fund_collections', retry=horsies.Retry.none())
async def _collections(attempt: horsies.AsyncAttempt, value: Collections) -> horsies.TaskResult[Collections]:
    _ = attempt
    return horsies.Ok(value)


@_task('fund_person', retry=horsies.Retry.none())
async def _person(attempt: horsies.AsyncAttempt, value: Person) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'{value.first} {value.last} ({value.age + 1})')


@_task('fund_point', retry=horsies.Retry.none())
async def _point(attempt: horsies.AsyncAttempt, value: Point) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.x * 10 + value.y)


@_task('fund_nested', retry=horsies.Retry.none())
async def _nested(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[Nested]:
    _ = attempt
    return horsies.Ok(Nested(label=value, points=[Point(1, 2), Point(3, 4)], index={'a': [1, 2], 'b': []}))


@_task('fund_data_error', retry=horsies.Retry.none())
async def _data_error(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, DataErr]:
    _ = attempt
    return horsies.Err(DataErr(detail_text=value, extra={'a': 1}))


@_task('fund_raises', retry=horsies.Retry.none())
async def _raises(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    raise ValueError(f'bad value {value}')


@_task('fund_wrong_type', retry=horsies.Retry.none())
async def _wrong_type(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)  # type: ignore[arg-type]  # SAFETY: the test returns a str from an int task on purpose: the result check must refuse it


@_task('fund_unencodable', retry=horsies.Retry.none())
async def _unencodable(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(object())  # type: ignore[arg-type]  # SAFETY: the test returns a value that no codec can encode on purpose


@_task('fund_returns_none', retry=horsies.Retry.none())
async def _returns_none(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return None  # type: ignore[return-value]  # SAFETY: the test returns no result on purpose: the result check must refuse it


@_task(
    'fund_always_fails',
    retry=horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(RetryableErr,)),
)
async def _always_fails(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, RetryableErr]:
    _ = value
    return horsies.Err(RetryableErr(attempt=attempt.number))


@_task(
    'fund_fails_then_succeeds',
    retry=horsies.Retry.fixed(max_attempts=4, delay=timedelta(seconds=2), on=(RetryableErr,)),
)
async def _fails_then_succeeds(attempt: horsies.AsyncAttempt, succeed_on: int) -> horsies.TaskResult[str, RetryableErr]:
    if attempt.number < succeed_on:
        return horsies.Err(RetryableErr(attempt=attempt.number))
    return horsies.Ok(f'succeeded on {attempt.number}')


@_task(
    'fund_exponential',
    retry=horsies.Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=30),
        max_delay=timedelta(minutes=10),
        jitter_pct=0,
        on=(RetryableErr,),
    ),
)
async def _exponential(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, RetryableErr]:
    _ = value
    return horsies.Err(RetryableErr(attempt=attempt.number))


@_task(
    'fund_listed_error_once',
    retry=horsies.Retry.fixed(max_attempts=2, delay=timedelta(seconds=2), on=(RetryableErr,)),
)
async def _listed_error_once(
    attempt: horsies.AsyncAttempt, value: str
) -> horsies.TaskResult[str, RetryableErr | OtherErr]:
    _ = value
    if attempt.number == 1:
        return horsies.Err(RetryableErr(attempt=1))
    return horsies.Err(OtherErr(attempt=attempt.number))


@_task(
    'fund_unlisted_error',
    retry=horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(RetryableErr,)),
)
async def _unlisted_error(
    attempt: horsies.AsyncAttempt, value: str
) -> horsies.TaskResult[str, RetryableErr | OtherErr]:
    _ = value
    return horsies.Err(OtherErr(attempt=attempt.number))


@_task('fund_fast_queue', queue=Q_FAST, retry=horsies.Retry.none())
async def _fast_queue(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'fast:{value}')


@_task('fund_slow_queue', queue=Q_SLOW, retry=horsies.Retry.none())
async def _slow_queue(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'slow:{value}')


@_task('fund_default_queue', retry=horsies.Retry.none())
async def _default_queue(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'default:{value}')


@_task(
    'fund_retry_deadline',
    retry=horsies.Retry.fixed(max_attempts=4, delay=timedelta(seconds=30), on=(RetryableErr,)),
)
async def _retry_deadline(attempt: horsies.AsyncAttempt, succeed_on: int) -> horsies.TaskResult[str, RetryableErr]:
    if attempt.number < succeed_on:
        return horsies.Err(RetryableErr(attempt=attempt.number))
    return horsies.Ok(f'succeeded on {attempt.number}')


@_task('fund_echo', retry=horsies.Retry.none())
async def _echo(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value)


DEFS = horsies.Definitions(
    tasks=(
        _scalars,
        _collections,
        _person,
        _point,
        _nested,
        _data_error,
        _raises,
        _wrong_type,
        _unencodable,
        _returns_none,
        _always_fails,
        _fails_then_succeeds,
        _exponential,
        _listed_error_once,
        _unlisted_error,
        _fast_queue,
        _slow_queue,
        _default_queue,
        _retry_deadline,
        _echo,
    ),
)


async def _open(db_url: str) -> horsies.TestRuntime:
    res = await horsies.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(res, horsies.Ok), f'TestRuntime.create failed: {res}'
    return res.value


async def _idle(rt: horsies.TestRuntime) -> None:
    res = await rt.run_until_idle(max_items=500)
    assert isinstance(res, horsies.Ok), f'run_until_idle failed: {res}'


async def _send_and_run[In, T, E](
    rt: horsies.TestRuntime, task: horsies.Task[In, T, E], value: In, *, deadline: horsies.Deadline | None = None
) -> horsies.TaskWaitOutcome[T, E]:
    sent = await rt.app.send(task, value, deadline=deadline)
    assert isinstance(sent, horsies.Sent), sent
    await _idle(rt)
    return await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))


async def _attempts(rt: horsies.TestRuntime, run: horsies.AnyTaskRunRef) -> tuple[horsies.AttemptFacts, ...]:
    found = await rt.app.attempts(run)
    assert isinstance(found, horsies.Found), found
    return found.value


async def _task_state(rt: horsies.TestRuntime, run: horsies.AnyTaskRunRef) -> horsies.TaskRunState:
    found = await rt.app.state(run)
    assert isinstance(found, horsies.Found), found
    return found.value


# --- argument and result types


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_receives_and_returns_int_float_str_bool_and_none(db_url: str) -> None:
    value = Scalars(whole=-7, fraction=2.5, text='héllo "quoted"', flag=True, nothing=None)
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _scalars, value)
    assert isinstance(out, horsies.Completed), out
    assert out == horsies.Completed(value)
    assert isinstance(out.value.whole, int) and isinstance(out.value.fraction, float)
    assert out.value.flag is True and out.value.nothing is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_receives_and_returns_a_list_a_dict_and_a_tuple(db_url: str) -> None:
    value = Collections(numbers=[3, 1, 2], mapping={'b': 2, 'a': 1}, pair=(9, 'nine'))
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _collections, value)
    assert isinstance(out, horsies.Completed)
    assert out.value.numbers == [3, 1, 2]
    assert out.value.mapping == {'a': 1, 'b': 2}
    # The typed codec reads a tuple field back as the tuple that its annotation names.
    assert out.value.pair == (9, 'nine') and isinstance(out.value.pair, tuple)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_receives_a_pydantic_model(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _person, Person(first='Ada', last='Lovelace', age=36))
    assert out == horsies.Completed('Ada Lovelace (37)')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_receives_a_dataclass_and_uses_its_fields(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _point, Point(x=4, y=2))
    assert out == horsies.Completed(42)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_returns_a_nested_value_and_the_caller_reads_it(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _nested, 'tree')
    assert out == horsies.Completed(
        Nested(label='tree', points=[Point(1, 2), Point(3, 4)], index={'a': [1, 2], 'b': []})
    )


# --- errors


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_explicit_error_result_keeps_its_code_and_its_fields(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _data_error, 'disk full')
    assert out == DataErr(detail_text='disk full', extra={'a': 1})
    assert isinstance(out, DataErr), out
    # SAFETY: the error decorator sets `__horsies_error_code__` on the error class; the protocol lets the test read it
    assert cast('_CodedError', out).__horsies_error_code__ == 'DATA_ERR'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_uncaught_exception_fails_the_task_as_unhandled_exception(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_raises, 'x')
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        attempts = await _attempts(rt, sent.run)
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.BuiltInFailure), out
    assert out.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert out.reason.detail is not None
    assert 'ValueError' in out.reason.detail and 'bad value x' in out.reason.detail
    assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded)
    assert isinstance(attempts[0].end, horsies.AttemptEndedByHorsies)
    assert attempts[0].end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_return_value_of_the_wrong_type_fails_as_return_type_mismatch(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _wrong_type, 'not an int')
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.BuiltInFailure), out
    assert out.reason.code is horsies.BuiltInCode.RETURN_TYPE_MISMATCH


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_return_value_that_cannot_be_encoded_fails_as_return_type_mismatch(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _unencodable, 'a')
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.BuiltInFailure), out
    assert out.reason.code is horsies.BuiltInCode.RETURN_TYPE_MISMATCH


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_returns_none_fails_as_return_not_a_task_result(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _returns_none, 'a')
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.BuiltInFailure), out
    assert out.reason.code is horsies.BuiltInCode.RETURN_NOT_A_TASK_RESULT


class _ReservedCodeErr(horsies.Error, code='TASK_TIMEOUT'):
    reason: str


@_task('fund_reserved_code', retry=horsies.Retry.none())
async def _reserved_code(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, _ReservedCodeErr]:
    _ = attempt
    return horsies.Err(_ReservedCodeErr(reason=value))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_declares_an_error_with_a_built_in_code_is_refused_at_create(db_url: str) -> None:
    defs = horsies.Definitions(tasks=(_reserved_code,))
    res = await horsies.TestRuntime.create(defs, url=db_url)
    assert isinstance(res, horsies.Err), res
    assert isinstance(res.error, horsies.InvalidConfig), res
    assert 'TASK_TIMEOUT' in res.error.detail


# --- retries


@pytest.mark.integration
@pytest.mark.asyncio
async def test_when_the_retries_are_used_up_the_task_fails_with_the_last_error(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_always_fails, 'x')
        assert isinstance(sent, horsies.Sent), sent
        for _ in range(3):
            await _idle(rt)
            assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        attempts = await _attempts(rt, sent.run)
    assert out == RetryableErr(attempt=3)
    assert [a.number for a in attempts] == [1, 2, 3]
    assert all(isinstance(a, horsies.AttemptEnded) and isinstance(a.end, horsies.AttemptFailed) for a in attempts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_fails_and_then_succeeds_completes_with_the_later_result(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails_then_succeeds, 3)
        assert isinstance(sent, horsies.Sent), sent
        for _ in range(2):
            await _idle(rt)
            assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        attempts = await _attempts(rt, sent.run)
    assert out == horsies.Completed('succeeded on 3')
    assert [type(a.end).__name__ for a in attempts if isinstance(a, horsies.AttemptEnded)] == [
        'AttemptFailed',
        'AttemptFailed',
        'AttemptCompleted',
    ]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_exponential_retry_waits_open_and_each_delay_is_double_the_one_before(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_exponential, 'x')
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        waiting = await _task_state(rt, sent.run)
        assert isinstance(waiting.state, horsies.TaskRunOpen), waiting.state
        assert waiting.state.code is horsies.TaskRunStateCode.WAITING
        assert len(await _attempts(rt, sent.run)) == 1
        # delay before attempt 2 = base (30 s); before attempt 3 = 2 * base (60 s)
        assert isinstance(await rt.clock.advance(timedelta(seconds=28)), horsies.Ok)
        await _idle(rt)
        assert len(await _attempts(rt, sent.run)) == 1
        assert isinstance(await rt.clock.advance(timedelta(seconds=4)), horsies.Ok)
        await _idle(rt)
        assert len(await _attempts(rt, sent.run)) == 2
        assert isinstance(await rt.clock.advance(timedelta(seconds=56)), horsies.Ok)
        await _idle(rt)
        assert len(await _attempts(rt, sent.run)) == 2
        assert isinstance(await rt.clock.advance(timedelta(seconds=8)), horsies.Ok)
        await _idle(rt)
        attempts = await _attempts(rt, sent.run)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert [a.number for a in attempts] == [1, 2, 3]
    assert out == RetryableErr(attempt=3)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_listed_error_code_is_retried_once_and_the_task_then_fails(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_listed_error_once, 'x')
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        attempts = await _attempts(rt, sent.run)
    assert out == OtherErr(attempt=2)
    assert len(attempts) == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_error_code_that_the_policy_does_not_list_is_not_retried(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _unlisted_error, 'x')
        assert isinstance(await rt.clock.advance(timedelta(seconds=10)), horsies.Ok)
        await _idle(rt)
        sent = await rt.app.send(_unlisted_error, 'y')
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        attempts = await _attempts(rt, sent.run)
    assert out == OtherErr(attempt=1)
    assert len(attempts) == 1


# --- queues


@pytest.mark.integration
@pytest.mark.asyncio
async def test_tasks_sent_to_each_queue_run_and_return_their_own_value(db_url: str) -> None:
    async with await _open(db_url) as rt:
        fast = await rt.app.send(_fast_queue, 1)
        slow = await rt.app.send(_slow_queue, 2)
        plain = await rt.app.send(_default_queue, 3)
        assert isinstance(fast, horsies.Sent) and isinstance(slow, horsies.Sent) and isinstance(plain, horsies.Sent)
        await _idle(rt)
        assert await rt.app.wait(fast.run, max_wait=timedelta(seconds=5)) == horsies.Completed('fast:1')
        assert await rt.app.wait(slow.run, max_wait=timedelta(seconds=5)) == horsies.Completed('slow:2')
        assert await rt.app.wait(plain.run, max_wait=timedelta(seconds=5)) == horsies.Completed('default:3')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_completed_task_stores_the_name_of_its_queue(db_url: str) -> None:
    async with await _open(db_url) as rt:
        fast = await rt.app.send(_fast_queue, 1)
        slow = await rt.app.send(_slow_queue, 2)
        plain = await rt.app.send(_default_queue, 3)
        assert isinstance(fast, horsies.Sent) and isinstance(slow, horsies.Sent) and isinstance(plain, horsies.Sent)
        await _idle(rt)
        queues = [(await _task_state(rt, s.run)).queue for s in (fast, slow, plain)]
    assert all(isinstance(q, horsies.OnQueue) for q in queues), queues
    assert [q.name for q in queues if isinstance(q, horsies.OnQueue)] == ['fast', 'slow', 'default']


# --- deadlines


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_whose_deadline_is_still_ahead_runs_and_completes(db_url: str) -> None:
    async with await _open(db_url) as rt:
        out = await _send_and_run(rt, _echo, 'in time', deadline=horsies.Deadline.first_attempt(timedelta(minutes=5)))
    assert out == horsies.Completed('in time')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_sent_with_a_deadline_that_is_already_past_is_never_claimed(db_url: str) -> None:
    async with await _open(db_url) as rt:
        now = await rt.clock.now()
        assert isinstance(now, horsies.Ok)
        past = now.value - timedelta(minutes=5)
        sent = await rt.app.send(_echo, 'late', deadline=horsies.Deadline.first_attempt(past))
        if isinstance(sent, horsies.Sent):
            await _idle(rt)
            out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
            attempts = await _attempts(rt, sent.run)
            assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.DeadlinePassed), out
            assert attempts == ()
        else:
            assert isinstance(sent, horsies.NotSent), sent


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_retry_that_would_begin_after_the_deadline_is_not_run(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(
            _retry_deadline, 3, deadline=horsies.Deadline.every_attempt(timedelta(seconds=45))
        )
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)  # attempt 1 fails at t0; attempt 2 is due at t0 + 30 s, inside the deadline
        assert isinstance(await rt.clock.advance(timedelta(seconds=31)), horsies.Ok)
        await _idle(rt)  # attempt 2 fails; attempt 3 is due at about t0 + 61 s, after the deadline
        assert isinstance(await rt.clock.advance(timedelta(seconds=31)), horsies.Ok)
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        attempts = await _attempts(rt, sent.run)
    assert [a.number for a in attempts] == [1, 2], attempts
    assert not isinstance(out, horsies.Completed), out


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retries_that_all_fit_inside_the_deadline_run_and_complete(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(
            _retry_deadline, 3, deadline=horsies.Deadline.every_attempt(timedelta(minutes=10))
        )
        assert isinstance(sent, horsies.Sent), sent
        for _ in range(2):
            await _idle(rt)
            assert isinstance(await rt.clock.advance(timedelta(seconds=31)), horsies.Ok)
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert out == horsies.Completed('succeeded on 3')


# --- run facts


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_completed_task_has_its_claim_start_and_end_times(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_echo, 'facts')
        assert isinstance(sent, horsies.Sent), sent
        before = await _task_state(rt, sent.run)
        assert isinstance(before.state, horsies.TaskRunOpen)
        await _idle(rt)
        state = await _task_state(rt, sent.run)
        attempts = await _attempts(rt, sent.run)
    assert isinstance(state.state, horsies.RunEnded) and state.state.end is horsies.RunEndKind.COMPLETED
    assert len(attempts) == 1 and isinstance(attempts[0], horsies.AttemptEnded)
    attempt = attempts[0]
    assert isinstance(attempt.end, horsies.AttemptCompleted)
    assert isinstance(attempt.began_at, datetime)
    assert state.sent_at <= attempt.claimed_at <= attempt.began_at <= attempt.end.ended_at


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_state_of_a_completed_task_names_the_task_the_queue_and_its_times(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fast_queue, 5)
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        state = await _task_state(rt, sent.run)
        attempts = await _attempts(rt, sent.run)
    assert state.task_name == 'fund_fast_queue'
    assert isinstance(state.state, horsies.RunEnded) and state.state.end is horsies.RunEndKind.COMPLETED
    assert isinstance(state.queue, horsies.OnQueue) and state.queue.name == 'fast'
    first = attempts[0]
    assert isinstance(first, horsies.AttemptEnded) and first.began_at is not None
    assert isinstance(first.end, horsies.AttemptCompleted)
