# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Retry bounds, the fencing token of each attempt, and the size of a stored input counted in UTF-8 bytes (second set, part 2)."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

import horsies

MAX_ATTEMPTS_LOW, MAX_ATTEMPTS_HIGH = 2, 32_767
"""`Retry.exponential` doc of the stub: `max_attempts` 2 to 32,767; it counts every attempt."""


class Again(horsies.Error, code='SS2_AGAIN'):
    number: int


def _task_with(retry: horsies.Retry, name: str) -> Any:
    @horsies.task(
        name,
        execution=horsies.Execution.ISOLATED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retention=horsies.Retention.days(1),
        retry=retry,
    )
    def body(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int, Again]:
        _ = attempt
        return horsies.Ok(value)

    return body


def _fixed(attempts: int) -> horsies.Retry:
    return horsies.Retry.fixed(max_attempts=attempts, delay=timedelta(seconds=1), on=(Again,))


def _exponential(attempts: int) -> horsies.Retry:
    return horsies.Retry.exponential(
        max_attempts=attempts, base=timedelta(seconds=1), max_delay=timedelta(seconds=10), jitter_pct=0, on=(Again,)
    )


# --- the bounds of the attempt count


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('policy', [_fixed, _exponential], ids=['fixed', 'exponential'])
@pytest.mark.parametrize('attempts', [MAX_ATTEMPTS_LOW, 3, MAX_ATTEMPTS_HIGH])
async def test_a_retry_policy_with_an_attempt_count_inside_the_bounds_is_accepted(
    db_url: str, policy: Any, attempts: int
) -> None:
    task = _task_with(policy(attempts), f'ss2_in_{policy.__name__}_{attempts}')
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(task,)), url=db_url)
    assert isinstance(created, horsies.Ok), created
    await created.value.close()


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason='retry bounds: a policy with max_attempts of 0, 1 or 32768 is accepted by create, check and the test '
    'runtime; the stub says 2 to 32,767 (Retry.exponential); no check code names the bound',
)
@pytest.mark.parametrize('policy', [_fixed, _exponential], ids=['fixed', 'exponential'])
@pytest.mark.parametrize('attempts', [0, 1, MAX_ATTEMPTS_HIGH + 1])
async def test_a_retry_policy_with_an_attempt_count_outside_the_bounds_is_refused_naming_the_number(
    db_url: str, policy: Any, attempts: int
) -> None:
    task = _task_with(policy(attempts), f'ss2_out_{policy.__name__}_{attempts}')
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(task,)), url=db_url)
    assert isinstance(created, horsies.Err), 'an attempt count outside 2 to 32,767 was accepted'
    assert isinstance(created.error, horsies.InvalidConfig), created
    assert str(attempts) in created.error.detail, created.error.detail


# --- the fencing token of each attempt

_SEEN: list[tuple[str, int, int, str]] = []


class Retried(horsies.Error, code='SS2_RETRIED'):
    number: int


def _retrying(name: str, **extra: Any) -> Any:
    return horsies.task(
        name,
        timeout=timedelta(seconds=10),
        retention=horsies.Retention.days(1),
        retry=horsies.Retry.fixed(max_attempts=4, delay=timedelta(seconds=2), on=(Retried,)),
        **extra,
    )


@_retrying('ss2_token_isolated_def', execution=horsies.Execution.ISOLATED, cancel_grace=timedelta(seconds=1))
def _isolated_def(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[str, Retried]:
    _SEEN.append(('isolated_def', attempt.number, attempt.fencing_token, attempt.run.to_text()))
    if attempt.number < 4:
        return horsies.Err(Retried(number=attempt.number))
    return horsies.Ok(f'{value}')


@_retrying('ss2_token_isolated_async', execution=horsies.Execution.ISOLATED, cancel_grace=timedelta(seconds=1))
async def _isolated_async(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[str, Retried]:
    _SEEN.append(('isolated_async', attempt.number, attempt.fencing_token, attempt.run.to_text()))
    if attempt.number < 4:
        return horsies.Err(Retried(number=attempt.number))
    return horsies.Ok(f'{value}')


@_retrying('ss2_token_thread', execution=horsies.Execution.SHARED)
def _thread(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[str, Retried]:
    _SEEN.append(('thread', attempt.number, attempt.fencing_token, attempt.run.to_text()))
    if attempt.number < 4:
        return horsies.Err(Retried(number=attempt.number))
    return horsies.Ok(f'{value}')


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['isolated_def', 'isolated_async', 'thread'])
async def test_the_fencing_token_of_each_attempt_grows_with_the_attempt_number_and_the_run_id_stays_the_same(
    db_url: str, kind: str
) -> None:
    tasks = {'isolated_def': _isolated_def, 'isolated_async': _isolated_async, 'thread': _thread}
    _SEEN.clear()
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=tuple(tasks.values())), url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(tasks[kind], 7)
        assert isinstance(sent, horsies.Sent), sent
        for _ in range(4):
            assert isinstance(await rt.run_until_idle(max_steps=200), horsies.Ok)
            assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    seen = [row for row in _SEEN if row[0] == kind]
    assert end == horsies.Completed('7'), end
    assert [row[1] for row in seen] == [1, 2, 3, 4]
    assert [row[2] for row in seen] == [1, 2, 3, 4], 'the token of attempt n is n for a run that is not a rerun'
    assert {row[3] for row in seen} == {sent.run.id.to_text()}


# --- the size of a stored input is counted in bytes


@horsies.task(
    'ss2_text',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(1),
)
def _text(attempt: horsies.Attempt, value: str) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(len(value))


STORED_VALUE_LIMIT_BYTES = 8 * 1024 * 1024
"""`Cluster.stored_value_limit_bytes`: 8,388,608 by default (stub of `Cluster`)."""


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_is_refused_by_the_utf_8_bytes_of_its_text_and_writes_nothing_while_ascii_of_that_length_goes(
    db_url: str,
) -> None:
    characters = STORED_VALUE_LIMIT_BYTES // 2 + 1024  # 4 MiB + 1 KiB characters: 8 MiB + 2 KiB bytes at 2 bytes each
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(_text,)), url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        two_bytes_each = await rt.app.send(_text, 'é' * characters)
        runs_after_refusal = await _run_count(db_url)
        ascii_text = await rt.app.send(_text, 'e' * characters)
        runs_after_ascii = await _run_count(db_url)
    assert isinstance(two_bytes_each, horsies.NotSent) and isinstance(two_bytes_each.reason, horsies.DeployError)
    assert two_bytes_each.reason.code is horsies.DeployCode.VALUE_OVER_REGISTERED_LIMIT, two_bytes_each
    detail = two_bytes_each.reason.detail
    assert f'limit of {STORED_VALUE_LIMIT_BYTES} bytes' in detail, detail
    stored_bytes = int(detail.split('stored input of ')[1].split(' bytes')[0])
    assert stored_bytes > characters * 2, 'the size is counted in UTF-8 bytes, not in characters'
    assert runs_after_refusal == 0, 'a refused send enqueues nothing'
    assert isinstance(ascii_text, horsies.Sent) and runs_after_ascii == 1, ascii_text


async def _run_count(db_url: str) -> int:
    import psycopg

    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute('SELECT count(*) FROM horsies.horsies_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


# --- the bounds of the timeout and of the cancel grace


def _shared_async_task(name: str, timeout: timedelta, grace: timedelta) -> Any:
    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timeout,
        cancel_grace=grace,
        retention=horsies.Retention.days(1),
    )
    async def body(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value)

    return body


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('timeout', 'grace'),
    [
        (timedelta(seconds=1), timedelta(milliseconds=1)),
        (timedelta(seconds=5), timedelta(seconds=3600)),
        (timedelta(days=49), timedelta(seconds=5)),
    ],
    ids=['timeout_of_one_second_grace_of_one_ms', 'grace_of_an_hour', 'timeout_of_49_days'],
)
async def test_a_timeout_and_a_cancel_grace_on_their_bounds_are_accepted(db_url: str, timeout: timedelta, grace: timedelta) -> None:
    task = _shared_async_task(f'ss2_bound_ok_{int(timeout.total_seconds())}_{grace.microseconds}', timeout, grace)
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(task,)), url=db_url)
    assert isinstance(created, horsies.Ok), created
    await created.value.close()


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason='task bounds: the stub says `timeout` 1 s to 49.7 days and `cancel_grace` above 0; create, check and the '
    'test runtime accept a timeout of 500 ms or 999 ms, a timeout of 50 days and a cancel grace of 0',
)
@pytest.mark.parametrize(
    ('timeout', 'grace'),
    [
        (timedelta(milliseconds=500), timedelta(seconds=1)),
        (timedelta(milliseconds=999), timedelta(seconds=1)),
        (timedelta(days=50), timedelta(seconds=1)),
        (timedelta(seconds=5), timedelta(0)),
    ],
    ids=['timeout_500_ms', 'timeout_999_ms', 'timeout_50_days', 'grace_zero'],
)
async def test_a_timeout_or_a_cancel_grace_outside_its_bounds_is_refused_at_create(
    db_url: str, timeout: timedelta, grace: timedelta
) -> None:
    task = _shared_async_task(f'ss2_bound_out_{int(timeout.total_seconds() * 1000)}_{grace.microseconds}', timeout, grace)
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(task,)), url=db_url)
    assert isinstance(created, horsies.Err), 'a value outside the bounds of the stub was accepted'
    assert isinstance(created.error, horsies.InvalidConfig), created
