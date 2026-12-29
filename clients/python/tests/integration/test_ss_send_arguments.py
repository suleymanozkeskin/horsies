# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The arguments of a send on the test runtime: each argument that is out of its range is refused with its code and
the name of the argument, and nothing is written; the arguments that are in range are stored on the run; the
retention of a run is bound to 1 to 18,250 days; a closed app refuses its calls."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

import perennial

import perennial.sets
from tests.flow_support import FlowError, Num, open_runtime, run_idle, table_count
from tests.ss_support import uuid_of
from tests.task_support import shared_task


@perennial.task(
    'ss5_const',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _const(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


DEFINITIONS = perennial.Definitions(tasks=(_const,))
LONG_KEY = 'k' * 256
LARGEST_KEY = 'k' * 255
KEEP = timedelta(days=1)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


async def _state(runtime: perennial.TestRuntime, run: perennial.AnyTaskRunRef) -> perennial.TaskRunFacts:
    found = await runtime.app.state(run)
    assert isinstance(found, perennial.Found), found
    return found.value


def _refused_call(
    outcome: perennial.sets.SendOutcome[perennial.AnyTaskRunRef] | perennial.sets.KeyedSendOutcome[perennial.AnyTaskRunRef],
    code: perennial.InvalidCallCode,
    field_in_detail: str,
) -> None:
    assert isinstance(outcome, perennial.NotSent | perennial.NotStarted), outcome
    reason = outcome.reason
    assert isinstance(reason, perennial.InvalidCall), outcome
    assert reason.code is code, outcome
    assert reason.retry is perennial.RetryCondition.AFTER_CALL_CHANGE, outcome
    assert reason.subject.call is perennial.CallName.SEND, outcome
    assert field_in_detail in reason.detail, reason.detail


# --- arguments out of their range ------------------------------------------------------------------------------

_OUT_OF_RANGE: list[Any] = [
    pytest.param(
        {'priority': 0}, perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'priority', id='priority-0'
    ),
    pytest.param(
        {'priority': 101}, perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'priority', id='priority-101'
    ),
    pytest.param(
        {'priority': 2**31}, perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'priority', id='priority-2-pow-31'
    ),
    pytest.param(
        {'delay': timedelta(seconds=-1)}, perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, 'delay', id='delay-negative'
    ),
    pytest.param(
        {'delay': timedelta(days=36500 * 10)},
        perennial.InvalidCallCode.DURATION_OUT_OF_RANGE,
        'delay',
        id='delay-above-the-bound',
    ),
    pytest.param(
        {'start_by': perennial.FirstAttempt(datetime(2000, 1, 1, tzinfo=timezone.utc))},
        perennial.InvalidCallCode.DEADLINE_NOT_AFTER_DUE_TIME,
        'start_by',
        id='deadline-before-the-due-time',
    ),
    pytest.param(
        {'retention': perennial.Retention.days(0)}, perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'retention', id='retention-0'
    ),
    pytest.param(
        {'retention': perennial.Retention.days(18251)},
        perennial.InvalidCallCode.COUNT_OUT_OF_RANGE,
        'retention',
        id='retention-18251',
    ),
]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(('arguments', 'code', 'field_name'), _OUT_OF_RANGE)
async def test_a_send_with_an_argument_out_of_its_range_is_refused_with_the_code_and_the_name_of_the_argument_and_writes_nothing(
    db_url: str, arguments: dict[str, Any], code: perennial.InvalidCallCode, field_name: str  # SAFETY: the arguments of the send are keyword arguments of different types
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_const, Num(n=1), **arguments)
        written = await table_count(db_url, 'perennial_task_runs')
    _refused_call(refused, code, field_name)
    assert written == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_batch_of_no_item_is_refused_as_batch_empty_and_writes_nothing(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send_batch(_const, [])
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.BATCH_EMPTY, refused
    assert refused.reason.retry is perennial.RetryCondition.AFTER_CALL_CHANGE, refused
    assert refused.reason.subject.call is perennial.CallName.SEND_BATCH, refused
    assert written == 0


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('key', 'keep', 'code', 'field_name'),
    [
        pytest.param('', KEEP, perennial.InvalidCallCode.TEXT_SIZE_OUT_OF_RANGE, 'key', id='key-empty'),
        pytest.param(LONG_KEY, KEEP, perennial.InvalidCallCode.TEXT_SIZE_OUT_OF_RANGE, 'key', id='key-256-bytes'),
        pytest.param('k1', timedelta(days=-1), perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, 'keep', id='keep-negative'),
    ],
)
async def test_a_keyed_send_with_a_key_or_a_keep_out_of_its_range_is_refused_with_the_code_and_writes_nothing(
    db_url: str, key: str, keep: timedelta, code: perennial.InvalidCallCode, field_name: str
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send_keyed(_const, Num(n=1), key=perennial.Once(key, keep=keep))
        written = await table_count(db_url, 'perennial_task_runs')
        keys = await table_count(db_url, 'perennial_idempotency_keys')
    _refused_call(refused, code, field_name)
    assert (written, keys) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_input_that_cannot_be_encoded_is_refused_as_input_refused_and_writes_nothing(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_const, object())  # pyright: ignore[reportArgumentType]  # SAFETY: the input holds a value that the wire refuses on purpose: the test sends it to see the refusal
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert refused.reason.retry is perennial.RetryCondition.AFTER_CALL_CHANGE
    assert written == 0


# --- arguments that the call must refuse as a value, and that it raises for now --------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'arguments',
    [
        pytest.param({'delay': datetime(2030, 1, 1)}, id='delay-with-no-time-zone'),
        pytest.param(
            {'start_by': perennial.FirstAttempt(datetime(2030, 1, 1))}, id='start-by-with-no-time-zone'
        ),
    ],
)
async def test_a_send_with_a_time_that_has_no_time_zone_is_refused_as_time_zone_missing_and_does_not_raise(
    db_url: str, arguments: dict[str, Any]  # SAFETY: the arguments of the send are keyword arguments of different types
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_const, Num(n=1), **arguments)
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.TIME_ZONE_MISSING


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_with_a_delay_that_does_not_fit_64_bits_is_refused_as_duration_out_of_range_and_does_not_raise(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_const, Num(n=1), delay=timedelta(microseconds=2**63))
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.DURATION_OUT_OF_RANGE


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_send_with_a_key_that_utf_8_cannot_encode_is_refused_as_an_invalid_call_and_does_not_raise(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send_keyed(_const, Num(n=1), key=perennial.Once('\ud800', keep=KEEP))
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused


# --- arguments in range are stored on the run -------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_stores_its_priority_its_delay_its_deadline_and_its_key_on_the_run_and_the_largest_values_are_accepted(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        before = datetime.now(timezone.utc)
        sent = await runtime.app.send_keyed(
            _const,
            Num(n=8),
            key=perennial.Once(LARGEST_KEY, keep=KEEP),
            priority=100,
            delay=timedelta(seconds=90),
            start_by=perennial.FirstAttempt(timedelta(minutes=10)),
        )
        lowest = await runtime.app.send(_const, Num(n=9), priority=1)
        assert isinstance(sent, perennial.Sent) and isinstance(lowest, perennial.Sent), (sent, lowest)
        state = await _state(runtime, sent.run)
        lowest_state = await _state(runtime, lowest.run)
    assert state.priority == 100 and lowest_state.priority == 1
    assert state.idempotency_key == LARGEST_KEY
    assert timedelta(seconds=89) <= state.due_at - state.sent_at <= timedelta(seconds=91)
    assert before - timedelta(seconds=1) <= state.sent_at
    assert state.start_by is not None
    assert timedelta(minutes=10) - timedelta(seconds=1) <= state.start_by - state.due_at <= timedelta(minutes=10, seconds=1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_delayed_send_does_not_run_before_its_delay_and_runs_after_it(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_const, Num(n=3), delay=timedelta(seconds=30))
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        waiting = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=0))
        assert isinstance(await runtime.clock.advance(timedelta(seconds=31)), perennial.Ok)
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    # guarantee: S14
    assert isinstance(waiting, perennial.StillOpen), waiting
    assert ended == perennial.Completed(3)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('delayed', [False, True], ids=['immediate', 'delayed'])
async def test_a_keyed_send_stores_its_key_and_the_keep_window_of_one_day_on_the_immediate_and_on_the_delayed_send(
    db_url: str, delayed: bool
) -> None:
    delay = timedelta(minutes=5) if delayed else None
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send_keyed(_const, Num(n=1), key=perennial.Once('k1', keep=KEEP), delay=delay)
        assert isinstance(sent, perennial.Sent), sent
        state = await _state(runtime, sent.run)
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            cursor = await conn.execute(
                'SELECT keep, subject_kind FROM perennial.perennial_idempotency_keys WHERE subject_id = %s',
                (uuid_of(sent.run),),
            )
            row = await cursor.fetchone()
    assert state.idempotency_key == 'k1'
    assert row == (KEEP, 1)


# --- the retention of a run -------------------------------------------------------------------------------------


def _task_with_retention(days: int) -> perennial.Task[Num, int, FlowError]:
    @shared_task('ss5_retention', retention=perennial.Retention.days(days))
    async def retained(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
        _ = attempt
        return perennial.Ok(value.n)

    return retained


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('days', 'code', 'rule'),
    [
        (0, perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, 'a duration is above zero'),
        (-1, perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, 'a duration is above zero'),
        (18251, perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, 'the bound is 1..=18250'),
    ],
)
async def test_a_task_that_keeps_its_runs_for_a_number_of_days_outside_1_to_18250_is_refused_at_create_as_a_retention_problem(
    db_url: str, days: int, code: perennial.CheckProblemCode, rule: str
) -> None:
    """A length that is not above zero is its own cause (`DURATION_NOT_ABOVE_ZERO`); a length above the bound is
    `VALUE_OUT_OF_BOUND` (the core's parse of a declared duration, one cause, one code)."""
    created = await perennial.TestRuntime.create(perennial.Definitions(tasks=(_task_with_retention(days),)), url=db_url)
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    assert [(p.code, p.subject.text, p.detail) for p in created.error.problems] == [
        (code, 'retention classes', f'`retention days` is {days}; {rule}')
    ]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('days', [1, 18250])
async def test_a_task_that_keeps_its_runs_for_the_smallest_and_the_largest_number_of_days_is_accepted_at_create(
    db_url: str, days: int
) -> None:
    created = await perennial.TestRuntime.create(perennial.Definitions(tasks=(_task_with_retention(days),)), url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value:
        pass


# --- a refusal of the client needs no schema -------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_the_client_refuses_is_refused_the_same_on_a_database_with_no_schema_and_a_valid_send_there_is_a_deploy_error(
    db_url: str,
) -> None:
    created = perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        refused = await app.send(_const, Num(n=1), priority=0)
        valid = await app.send(_const, Num(n=1))
    _refused_call(refused, perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'priority')
    assert isinstance(valid, perennial.NotSent) and isinstance(valid.reason, perennial.DeployError), valid
    assert valid.reason.code is perennial.DeployCode.DATABASE_SCHEMA_OBJECT_MISSING


# --- a closed app -----------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_call_on_an_app_that_was_closed_raises_a_defect_that_names_the_closed_app(db_url: str) -> None:
    created = perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    app = created.value
    await app.close()
    with pytest.raises(perennial.PerennialDefect) as raised:
        await app.state(perennial.TaskRunRef.of_id(perennial.TaskRunId.parse('tr_AQEBoohxocGD9ZKJmlmEbqGyU5X5Eg').value))  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: `parse` gives an `Ok` or an `Err`; the text here is a valid run id
    assert 'close' in str(raised.value).lower(), str(raised.value)
