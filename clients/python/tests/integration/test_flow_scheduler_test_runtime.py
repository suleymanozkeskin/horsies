# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Code schedules on the test runtime: the stored state before a fire, and the fire of a due schedule at a step."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from zoneinfo import ZoneInfo

import psycopg
import pytest

import horsies
from tests.flow_support import FLOW_TASKS, FlowError, Num, ok_task, open_runtime, run_idle, task_run_count

_SCHEDULE = horsies.Schedule(
    'tr_every_minute',
    ok_task,
    Num(n=4),
    pattern=horsies.SchedulePattern.interval(timedelta(minutes=1)),
    timezone=ZoneInfo('UTC'),
    catch_up=1,
)
_CRON_SCHEDULE = horsies.Schedule(
    'tr_cron_days_and_weekdays',
    ok_task,
    Num(n=4),
    pattern=horsies.SchedulePattern.cron('0 9 1,15 * 1-5'),
    timezone=ZoneInfo('UTC'),
    catch_up=1,
)
DEFINITIONS = horsies.Definitions(tasks=FLOW_TASKS, schedules=horsies.ScheduleSet('test', (_SCHEDULE,)))


@dataclass(frozen=True)
class Tenant:
    tenant: str


_LIMIT = horsies.RunLimit('tr_refused_limit', initial_max_open=2, when_full=horsies.WhenFull.WAIT)


def _tenant_key(value: Tenant) -> str:
    return value.tenant


@horsies.task(
    'tr_keyed_ok',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    run_limit=_LIMIT.per_key(_tenant_key, field='tenant'),
)
async def keyed_ok_task(attempt: horsies.AsyncAttempt, value: Tenant) -> horsies.TaskResult[int, FlowError]:
    _ = attempt
    return horsies.Ok(1)


def _minute_schedule(name: str, target: horsies.Task[Tenant, int, FlowError], value: Tenant) -> horsies.Schedule:
    return horsies.Schedule(
        name,
        target,
        value,
        pattern=horsies.SchedulePattern.interval(timedelta(minutes=1)),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )


KEYED_SCHEDULE_NAME = 'tr_refused_limit_key'
UNREADABLE_SCHEDULE_NAME = 'tr_refused_unreadable'
KEYED_SCHEDULE = _minute_schedule(KEYED_SCHEDULE_NAME, keyed_ok_task, Tenant(tenant='acme'))
UNREADABLE_SCHEDULE = _minute_schedule(UNREADABLE_SCHEDULE_NAME, keyed_ok_task, Tenant(tenant='acme'))


async def _replace_stored_schedule_input(db_url: str, schedule_name: str, stored: bytes) -> None:
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        updated = await connection.execute(
            'UPDATE horsies.horsies_schedule_definitions d SET input = %s '
            'FROM horsies.horsies_schedule_names n '
            'WHERE n.schedule_name_id = d.schedule_name_id AND n.name = %s',
            (stored, schedule_name),
        )
        assert updated.rowcount == 1, updated.rowcount


async def _refused_fire_reads_code_without_defect(
    db_url: str, definitions: horsies.Definitions, schedule_name: str, stored: bytes, expected_code: str
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        registered = await runtime.app.feed.register('tr_refused_fire_reader', start=horsies.FeedStart.OLDEST, max_lag=timedelta(minutes=5))
        assert isinstance(registered, horsies.ReaderRegistered), registered
        await _replace_stored_schedule_input(db_url, schedule_name, stored)
        assert isinstance(await runtime.clock.advance(timedelta(minutes=2)), horsies.Ok)
        await run_idle(runtime)
        listed = await runtime.app.schedules.fires(schedule_name, page_size=10)
        read = await runtime.app.feed.read('tr_refused_fire_reader', after=registered.position, max_wait=timedelta(seconds=2))
    assert isinstance(listed, horsies.Found), listed
    refused = [item for item in listed.value.items if isinstance(item, horsies.FireRefused)]
    assert len(refused) >= 1, listed.value.items
    assert [item.code for item in refused] == [expected_code] * len(refused), refused
    assert isinstance(read, horsies.FeedWindow), read
    events = [
        entry.event
        for entry in read.events
        if isinstance(entry.event, horsies.ScheduleFireRefusedEvent) and entry.event.schedule == schedule_name
    ]
    assert len(events) >= 1, read.events
    assert [event.fire.code for event in events] == [expected_code] * len(events), events


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refused_fire_whose_stored_input_lacks_the_limit_key_reads_limit_key_invalid_in_fires_and_feed(
    db_url: str,
) -> None:
    definitions = horsies.Definitions(tasks=(keyed_ok_task,), schedules=horsies.ScheduleSet('test', (KEYED_SCHEDULE,)))
    await _refused_fire_reads_code_without_defect(
        db_url, definitions, KEYED_SCHEDULE_NAME, b'\x00{}', 'LIMIT_KEY_INVALID'
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refused_fire_whose_stored_input_does_not_decode_reads_stored_input_unreadable_in_fires_and_feed(
    db_url: str,
) -> None:
    definitions = horsies.Definitions(tasks=(keyed_ok_task,), schedules=horsies.ScheduleSet('test', (UNREADABLE_SCHEDULE,)))
    await _refused_fire_reads_code_without_defect(
        db_url, definitions, UNREADABLE_SCHEDULE_NAME, b'\x00not json', 'STORED_INPUT_UNREADABLE'
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_code_schedule_is_stored_with_a_next_fire_after_the_clock_and_no_fire_and_makes_no_run_before_it_is_due(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        now = await runtime.clock.now()
        assert isinstance(now, horsies.Ok), now
        state = await runtime.app.schedules.state('tr_every_minute')
        fires = await runtime.app.schedules.fires('tr_every_minute', page_size=10)
        await run_idle(runtime)
        runs = await task_run_count(db_url)
    assert isinstance(state, horsies.Found), state
    assert state.value.owner is horsies.ScheduleOwner.CODE
    assert state.value.state is horsies.ScheduleStateCode.FIRING
    assert state.value.next_fire_at is not None and state.value.next_fire_at > now.value
    assert isinstance(fires, horsies.Found) and fires.value.items == ()
    assert runs == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_schedule_that_is_due_on_the_test_clock_fires_at_the_next_step_and_its_task_run_completes(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        assert isinstance(await runtime.clock.advance(timedelta(minutes=2)), horsies.Ok)
        await run_idle(runtime)
        fires = await runtime.app.schedules.fires('tr_every_minute', page_size=10)
    assert isinstance(fires, horsies.Found), fires
    assert len(fires.value.items) >= 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cron_expression_whose_stored_form_is_longer_than_255_bytes_fires(db_url: str) -> None:
    runtime = await open_runtime(horsies.Definitions(tasks=FLOW_TASKS, schedules=horsies.ScheduleSet('test', (_CRON_SCHEDULE,))), db_url)
    async with runtime:
        # Seven days hold a weekday, so the schedule is due at least one time.
        assert isinstance(await runtime.clock.advance(timedelta(days=7)), horsies.Ok)
        await run_idle(runtime)
        fires = await runtime.app.schedules.fires('tr_cron_days_and_weekdays', page_size=10)
    assert isinstance(fires, horsies.Found), fires
    assert len(fires.value.items) >= 1


async def _schedule_is_registered(app: horsies.AsyncHorsies, name: str) -> bool:
    match await app.schedules.state(name):
        case horsies.Found():
            return True
        case horsies.NotRead(reason=horsies.DeployError(code=horsies.DeployCode.SCHEDULE_NOT_REGISTERED)):
            return False
        case horsies.NotRead(reason=horsies.ScheduleWasRemoved()):
            return False
        case other:
            raise AssertionError(other)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_schedule_sets_on_one_database_keep_the_schedules_of_each_other(db_url: str) -> None:
    def of_set(name: str, *schedules: horsies.Schedule) -> horsies.Definitions:
        return horsies.Definitions(tasks=FLOW_TASKS, schedules=horsies.ScheduleSet(name, schedules))

    first, second = _SCHEDULE._name, _CRON_SCHEDULE._name
    async with await open_runtime(of_set('billing', _SCHEDULE), db_url):
        pass
    async with await open_runtime(of_set('reports', _CRON_SCHEDULE), db_url) as runtime:
        assert await _schedule_is_registered(runtime.app, first)
        assert await _schedule_is_registered(runtime.app, second)
    async with await open_runtime(horsies.Definitions(tasks=FLOW_TASKS), db_url) as runtime:
        assert await _schedule_is_registered(runtime.app, first)
    refused = await horsies.TestRuntime.create(of_set('reports', _SCHEDULE), url=db_url)
    assert isinstance(refused, horsies.Err), refused
    assert isinstance(refused.error, horsies.DeployError), refused
    assert refused.error.code is horsies.DeployCode.SCHEDULE_NAME_OWNED_BY_OTHER_SET
    async with await open_runtime(of_set('billing'), db_url) as runtime:
        assert not await _schedule_is_registered(runtime.app, first)
        assert await _schedule_is_registered(runtime.app, second)
