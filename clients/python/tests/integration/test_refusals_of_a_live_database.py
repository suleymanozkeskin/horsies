"""Refusals that only some calls give, each met on a live database.

Each test matches the outcome on the reason and its code. The type of an outcome names every code that its call can
give, so the type checker refuses a match on a code that the type does not have."""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Never
from zoneinfo import ZoneInfo

import psycopg
import pytest

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.give_up_bounds import LOST_REPLY_GIVE_UP
from tests.task_support import WEEK, shared_graph, shared_task

DAY = timedelta(days=1)
MINUTE = timedelta(minutes=1)
UTC_ZONE = ZoneInfo('UTC')
FIRST = perennial.PublishedValue('first', str)
SECOND = perennial.PublishedValue('second', str)
TENANTS = perennial.RunLimit('refusals_tenants', initial_max_open=10, when_full=perennial.WhenFull.REFUSE)


@perennial.signal('refusals.go', buffer_limit=4)
@dataclass(frozen=True)
class _Go(perennial.Signal[Never]):
    tag: str


@dataclass(frozen=True)
class _ForTenant:
    tenant: str


@shared_task('refusals_echo', retention=WEEK)
async def _echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('refusals_per_tenant', retention=WEEK, run_limit=TENANTS.per_key(field='tenant'))
async def _per_tenant(attempt: perennial.AsyncAttempt, value: _ForTenant) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value.tenant)


@shared_task('refusals_next_build')
async def _next_build(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    """A task that no worker of these tests registers."""
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'refusals_stages',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(DAY),
    retention=WEEK,
    signals=(_Go,),
    published=(FIRST, SECOND),
)
async def _stages(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    """Publishes two values and waits for a signal that no test sends."""
    await ctx.publish(FIRST, value)
    await ctx.publish(SECOND, value)
    _taken = await ctx.wait(_Go.arrival(), until=timedelta(hours=12))
    return perennial.Ok(value)


@shared_graph('refusals_one_node', check_input='x', retention=WEEK)
def _one_node(g: perennial.GraphBuilder, value: str) -> perennial.GraphEnd[str]:
    node = g.task('node', _echo, value)
    return g.end(output=node, completes_when=perennial.AllOf(node))


DEFINITIONS = perennial.Definitions(tasks=(_echo, _per_tenant), workflows=(_stages, _one_node))


class _ForgetfulCodec(perennial.ValueCodec):
    """Turns each byte over. `key_is_gone`: the key of every value is destroyed."""

    def __init__(self) -> None:
        self.key_is_gone = False

    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        return bytes(byte ^ 0xFF for byte in data)

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        _ = context
        return None if self.key_is_gone else bytes(byte ^ 0xFF for byte in data)


@pytest.fixture
def other_db_url() -> Iterator[str]:
    """A second fresh database."""
    admin_url, db_name, url = create_temp_database()
    try:
        yield url
    finally:
        drop_temp_database(admin_url, db_name)


async def _open(db_url: str, definitions: perennial.Definitions = DEFINITIONS) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(
        definitions, url=db_url, give_up_after=LOST_REPLY_GIVE_UP
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _idle(rt: perennial.TestRuntime) -> None:
    result = await rt.run_until_idle(max_items=500)
    assert isinstance(result, perennial.Ok), result


async def _now(rt: perennial.TestRuntime) -> datetime:
    now = await rt.clock.now()
    assert isinstance(now, perennial.Ok), now
    return now.value


async def _pass_two_minutes(rt: perennial.TestRuntime) -> None:
    advanced = await rt.clock.advance(2 * MINUTE)
    assert isinstance(advanced, perennial.Ok), advanced


async def _pass_four_more_minutes(rt: perennial.TestRuntime) -> None:
    """With the two minutes before it, more than the five minutes in which a send can still arrive."""
    advanced = await rt.clock.advance(4 * MINUTE)
    assert isinstance(advanced, perennial.Ok), advanced


async def _waiting_stages(rt: perennial.TestRuntime) -> perennial.DurableRunRef[str, str, Never]:
    """A run of `_stages` that published its two values and waits."""
    started = await rt.app.start(_stages, 'x')
    assert isinstance(started, perennial.Started), started
    await _idle(rt)
    return started.run


async def _execute(db_url: str, statement: str) -> None:
    """Runs one statement of a deployment or of the sweep, which changes one row."""
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        cursor = await connection.execute(statement.encode())
        assert cursor.rowcount == 1, statement


# --- a deadline that passes before the call is applied


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_held_send_that_is_applied_after_its_deadline_is_not_sent(db_url: str) -> None:
    async with await _open(db_url) as rt:
        start_by = perennial.FirstAttempt(await _now(rt) + MINUTE)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                held = await rt.app.transaction(connection).after_commit.send_keyed(
                    _echo, 'late', key=perennial.Once('late', keep=DAY), start_by=start_by
                )
                assert isinstance(held, perennial.SendHeld), held
        await _pass_two_minutes(rt)
        await _idle(rt)
        answer = await rt.app.held_answer(held.call)
    match answer:
        case perennial.NotSent(
            reason=perennial.ApplyRefused(
                cause=perennial.InvalidCall(code=perennial.InvalidCallCode.DEADLINE_NOT_AFTER_DUE_TIME)
            )
        ):
            pass
        case _:
            pytest.fail(repr(answer))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refused_repeat_of_a_send_is_final_once_the_first_call_can_no_longer_arrive(
    db_url: str, other_db_url: str
) -> None:
    async with await _open(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        lost = await rt.app.send(_echo, 'late', start_by=perennial.FirstAttempt(await _now(rt) + MINUTE))
    assert isinstance(lost, perennial.MaybeSent), lost
    # The other database never saw a commit of the first call.
    async with await _open(other_db_url) as rt:
        await _pass_two_minutes(rt)
        early = await rt.app.repeat(lost)
        await _pass_four_more_minutes(rt)
        repeated = await rt.app.repeat(lost)
    match early:
        case perennial.MaybeSent(
            reason=perennial.LostReply(
                why=perennial.RepeatRefusedFirstMayArrive(refusal=perennial.InvalidCallCode.DEADLINE_NOT_AFTER_DUE_TIME)
            )
        ):
            pass
        case _:
            pytest.fail(repr(early))
    match repeated:
        case perennial.NotSent(
            reason=perennial.InvalidCall(code=perennial.InvalidCallCode.DEADLINE_NOT_AFTER_DUE_TIME)
        ):
            pass
        case _:
            pytest.fail(repr(repeated))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refused_repeat_of_a_batch_names_the_item_and_is_final_once_the_first_call_can_no_longer_arrive(
    db_url: str, other_db_url: str
) -> None:
    async with await _open(db_url) as rt:
        start_by = perennial.FirstAttempt(await _now(rt) + MINUTE)
        rt.lose_reply_until_give_up(perennial.CallName.SEND_BATCH)
        lost = await rt.app.send_batch(
            _echo, (perennial.SendItem('no bound'), perennial.SendItem('late', start_by=start_by))
        )
    assert isinstance(lost, perennial.MaybeBatchSent), lost
    async with await _open(other_db_url) as rt:
        await _pass_two_minutes(rt)
        early = await rt.app.repeat(lost)
        await _pass_four_more_minutes(rt)
        repeated = await rt.app.repeat(lost)
    match early:
        case perennial.MaybeBatchSent(
            reason=perennial.LostReply(
                why=perennial.RepeatRefusedFirstMayArrive(refusal=perennial.ReasonCode.BATCH_ITEM_REFUSED)
            )
        ):
            pass
        case _:
            pytest.fail(repr(early))
    match repeated:
        case perennial.NotSent(reason=perennial.BatchItemRefused(item=item, cause=cause)):
            assert item == 1, repeated
            assert cause.code is perennial.InvalidCallCode.DEADLINE_NOT_AFTER_DUE_TIME, repeated
        case _:
            pytest.fail(repr(repeated))


# --- a database that is not ready for the call


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_in_a_transaction_of_an_app_that_is_older_than_the_schema_names_the_schema(db_url: str) -> None:
    async with await _open(db_url):
        await _execute(
            db_url,
            'INSERT INTO perennial.perennial_migrations '
            '(version, description, installed_on, checksum, execution_time, min_compatible_version) '
            "SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) + 1 FROM perennial.perennial_migrations",
        )
        created = perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            async with await psycopg.AsyncConnection.connect(db_url) as connection:
                refused = await app.transaction(connection).now.send(_echo, 'x')
        await _execute(db_url, "DELETE FROM perennial.perennial_migrations WHERE description = 'later'")
    match refused:
        case perennial.NotSent(
            reason=perennial.CallerTransactionFailed(cause=perennial.DeployCode.DATABASE_SCHEMA_NEWER_THAN_CLIENT)
        ):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_schedule_created_before_the_cluster_settings_are_registered_names_them(db_url: str) -> None:
    async with await _open(db_url) as rt:
        await _execute(db_url, 'DELETE FROM perennial.perennial_cluster_settings')
        refused = await rt.app.schedules.create(
            'early', _echo, 'x', pattern=perennial.SchedulePattern.interval(DAY), timezone=UTC_ZONE, catch_up=1,
            reason='the first schedule',
        )
    match refused:
        case perennial.ScheduleNotCreated(
            reason=perennial.DeployError(code=perennial.DeployCode.CLUSTER_SETTINGS_NOT_REGISTERED)
        ):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_command_of_an_app_whose_clock_is_far_behind_names_the_clock(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _waiting_stages(rt)
        # The records of the commands before this time are swept.
        await _execute(
            db_url,
            'INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below) '
            "VALUES (2, now() + interval '1 day') "
            'ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below',
        )
        paused_run = await rt.app.pause(run, reason='stop')
        paused_queue = await rt.app.queues.pause('default', reason='stop')
    match (paused_run, paused_queue):
        case (
            perennial.NotApplied(reason=perennial.DeployError(code=perennial.DeployCode.CLIENT_CLOCK_SKEW_TOO_LARGE)),
            perennial.NotApplied(reason=perennial.DeployError(code=perennial.DeployCode.CLIENT_CLOCK_SKEW_TOO_LARGE)),
        ):
            pass
        case _:
            pytest.fail(repr((paused_run, paused_queue)))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_in_a_transaction_to_a_run_that_is_not_found_names_the_missing_retention_class(
    db_url: str, other_db_url: str
) -> None:
    """No worker registered a workflow in the database, so no class can hold the signal until its run is there."""
    async with await _open(other_db_url) as elsewhere:
        run = await _waiting_stages(elsewhere)
    async with await _open(db_url, perennial.Definitions(tasks=(_echo,))) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            refused = await rt.app.transaction(connection).after_commit.signal(
                perennial.DurableRunRef.of_id(run.id), _Go(tag='x')
            )
    match refused:
        case perennial.NotSignaled(
            reason=perennial.DeployError(code=perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED)
        ):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_answer_of_a_held_call_of_an_app_database_that_the_app_does_not_declare_names_the_config(
    db_url: str, other_db_url: str
) -> None:
    orders = perennial.AppDatabase(
        'orders', url=other_db_url, relay_wake=perennial.RelayWake.poll(timedelta(seconds=1))
    )
    async with await _open(db_url) as rt:
        created = perennial.AsyncPerennial.create(
            DEFINITIONS, database=perennial.Database(url=db_url), app_databases=(orders,)
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            installed = await app.ops.install_outbox('orders')
            assert isinstance(installed, perennial.OutboxInstalled), installed
            async with await psycopg.AsyncConnection.connect(other_db_url) as connection:
                async with connection.transaction():
                    held = await app.transaction(connection, database='orders').after_commit.send(_echo, 'x')
                    assert isinstance(held, perennial.SendHeld), held
        read = await rt.app.held_answer(held.call)
    match read:
        case perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.APP_DATABASE_NOT_IN_CONFIG)):
            pass
        case _:
            pytest.fail(repr(read))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_schedule_of_a_task_that_no_worker_registered_names_the_target(db_url: str) -> None:
    """The app of the next build creates a schedule before the first worker of that build starts."""
    next_build = perennial.Definitions(tasks=(_echo, _next_build))
    async with await _open(db_url):
        created = perennial.AsyncPerennial.create(next_build, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            refused = await app.schedules.create(
                'next', _next_build, 'x', pattern=perennial.SchedulePattern.interval(DAY), timezone=UTC_ZONE, catch_up=1,
                reason='a schedule of the next build',
            )
    match refused:
        case perennial.ScheduleNotCreated(
            reason=perennial.DeployError(code=perennial.DeployCode.SCHEDULE_TARGET_NOT_REGISTERED)
        ):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_to_a_queue_name_above_its_bound_names_the_unregistered_queue(db_url: str) -> None:
    queue = perennial.Queue('q' * 256, priority=1)
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_echo, 'x', queue=queue)
        batch = await rt.app.send_batch(_echo, (perennial.SendItem('x', queue=queue),))
    match (sent, batch):
        case (
            perennial.NotSent(reason=perennial.DeployError(code=perennial.DeployCode.QUEUE_NOT_REGISTERED)),
            perennial.NotSent(reason=perennial.DeployError(code=perennial.DeployCode.QUEUE_NOT_REGISTERED)),
        ):
            pass
        case _:
            pytest.fail(repr((sent, batch)))


# --- stored values that the call cannot use


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fire_whose_stored_input_has_no_key_of_the_run_limit_is_refused_for_the_input(db_url: str) -> None:
    async with await _open(db_url) as rt:
        created = await rt.app.schedules.create(
            'tenants', _per_tenant, _ForTenant(tenant='acme'), pattern=perennial.SchedulePattern.hourly(minute=0),
            timezone=UTC_ZONE, catch_up=1, reason='one run for each tenant',
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        # The input as an older definition of the task stored it: with no member `tenant`.
        await _execute(
            db_url,
            "UPDATE perennial.perennial_schedule_definitions d SET input = '\\x007b7d'::bytea "
            'FROM perennial.perennial_schedule_names n '
            "WHERE n.schedule_name_id = d.schedule_name_id AND n.name = 'tenants'",
        )
        fire_time = (await _now(rt)).replace(minute=0, second=0, microsecond=0)
        fired = await rt.app.schedules.fire('tenants', fire_time=fire_time, reason='by hand')
    match fired:
        case perennial.NotFired(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.INPUT_REFUSED)):
            pass
        case _:
            pytest.fail(repr(fired))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_whose_input_was_erased_names_the_unreadable_value(db_url: str) -> None:
    async with await _open(db_url):
        codec = _ForgetfulCodec()
        created = perennial.AsyncPerennial.create(
            DEFINITIONS, database=perennial.Database(url=db_url), value_codec=codec
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            sent = await app.send(_echo, 'secret')
            assert isinstance(sent, perennial.Sent), sent
            cancelled = await app.cancel(sent.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='not needed')
            assert isinstance(cancelled, perennial.Applied), cancelled
            codec.key_is_gone = True
            refused = await app.rerun(sent.run, reason='again')
    match refused:
        case perennial.NotRerun(reason=perennial.DeployError(code=perennial.DeployCode.RUN_VALUE_UNREADABLE)):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_client_with_no_codec_reads_which_workflow_a_run_is_a_run_of(db_url: str) -> None:
    async with await _open(db_url) as rt:
        created = perennial.AsyncPerennial.create(
            DEFINITIONS, database=perennial.Database(url=db_url), value_codec=_ForgetfulCodec()
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            # The codec encodes the text of the key, which the state of the run holds.
            started = await app.start_keyed(_stages, 'x', key=perennial.Once.forever('secret'))
            assert isinstance(started, perennial.Started), started
        found = await rt.app.workflow_run(started.run.id)
    match found:
        case perennial.Found(value=perennial.DurableRunRef() as run):
            assert (run.workflow_name, run.workflow_version) == ('refusals_stages', 1)
        case _:
            pytest.fail(repr(found))


# --- arguments of a read or a wait


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_change_token_of_another_wait_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _waiting_stages(rt)
        seen = await rt.app.wait_published(run, FIRST, max_wait=timedelta(0))
        assert isinstance(seen, perennial.Seen), seen
        value = await rt.app.wait_published(run, SECOND, after=seen.token, max_wait=timedelta(0))
        state = await rt.app.wait_change(run, after=seen.token, max_wait=timedelta(0))
    match (value, state):
        case (
            perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION)),
            perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_OF_ANOTHER_KIND)),
        ):
            pass
        case _:
            pytest.fail(repr((value, state)))


def _with_another_body(text: str, change: Callable[[bytes], bytes]) -> str:
    """The text form `text` with the body that `change` gives. A text form has a prefix of three characters and the
    base64 of two bytes of an envelope, the body and four bytes of a checksum."""
    raw = base64.urlsafe_b64decode(text[3:] + '==')
    checked = raw[:2] + change(raw[2:-4])
    checksum = hashlib.sha256(b'perennial.text_form.v1\0' + checked).digest()[:4]
    return text[:3] + base64.urlsafe_b64encode(checked + checksum).decode().rstrip('=')


def _as_a_newer_perennial_writes_it(cursor: perennial.PageCursor) -> perennial.PageCursor:
    """`cursor` with the next version in the first byte of its body."""
    text = _with_another_body(cursor.to_text(), lambda body: bytes((body[0] + 1,)) + body[1:])
    parsed = perennial.PageCursor.parse(text)
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_page_cursor_of_a_newer_perennial_is_refused_for_its_format(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _waiting_stages(rt)
        first = await rt.app.history(run, page_size=1)
        assert isinstance(first, perennial.Found) and first.value.next_page is not None, first
        newer = _as_a_newer_perennial_writes_it(first.value.next_page)
        refused = await rt.app.history(run, page_size=1, after=newer)
    match refused:
        case perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_FROM_NEWER_FORMAT)):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('number', (0, 2**31))
async def test_a_step_number_and_a_node_id_outside_their_bounds_are_refused(db_url: str, number: int) -> None:
    async with await _open(db_url) as rt:
        run = await _waiting_stages(rt)
        step = await rt.app.step(run, number, _echo)
        hooks = await rt.app.end_hooks(run, step=number)
        started = await rt.app.start(_one_node, 'x')
        assert isinstance(started, perennial.Started), started
        node = await rt.app.step(started.run, 'n' * 256, _echo)
    match (step, hooks, node):
        case (
            perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.COUNT_OUT_OF_RANGE)),
            perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.COUNT_OUT_OF_RANGE)),
            perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_SIZE_OUT_OF_RANGE)),
        ):
            pass
        case _:
            pytest.fail(repr((step, hooks, node)))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_output_position_of_an_attempt_that_does_not_exist_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_echo, 'x')
        assert isinstance(sent, perennial.Sent), sent
        position = perennial.OutputPosition(attempt=0, number=0)
        refused = await rt.app.wait_output(sent.run, after=position, max_wait=timedelta(0))
    match refused:
        case perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.COUNT_OUT_OF_RANGE)):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_key_of_a_run_limit_that_is_no_text_and_no_integer_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        refused = await rt.app.limits.list_runs('refusals_tenants', key=True, page_size=10)
    match refused:
        case perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.INPUT_REFUSED)):
            pass
        case _:
            pytest.fail(repr(refused))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_feed_position_past_the_last_event_of_its_group_is_ahead_of_the_feed(db_url: str) -> None:
    async with await _open(db_url) as rt:
        registered = await rt.app.feed.register('reader', start=perennial.FeedStart.OLDEST, max_lag=DAY)
        assert isinstance(registered, perennial.ReaderRegistered), registered
        _run = await _waiting_stages(rt)
        current = await rt.app.feed.current_position()
        assert isinstance(current, perennial.Found), current
        # The body of a position: the group (8 bytes), 1 for an event of the group, and the number of the event.
        event_900 = b'\x01' + (900).to_bytes(2, 'big')
        past = perennial.FeedPosition.parse(
            _with_another_body(current.value.to_text(), lambda body: body[:8] + event_900)
        )
        assert isinstance(past, perennial.Ok), past
        refused = await rt.app.feed.acknowledge_and_read('reader', acknowledge_to=past.value, max_wait=timedelta(0))
    assert isinstance(refused, perennial.NotRead), refused
    assert isinstance(refused.reason, perennial.FeedPositionAheadOfReader), refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_feed_reader_name_that_is_no_name_is_refused_as_a_name(db_url: str) -> None:
    async with await _open(db_url) as rt:
        for name in ('', 'n' * 256):
            registered = await rt.app.feed.register(name, start=perennial.FeedStart.NOW, max_lag=DAY)
            removed = await rt.app.feed.unregister(name)
            match (registered, removed):
                case (
                    perennial.ReaderNotRegistered(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.NAME_INVALID)),
                    perennial.ReaderNotRemoved(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.NAME_INVALID)),
                ):
                    pass
                case _:
                    pytest.fail(repr((registered, removed)))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_text_with_a_nul_character_is_refused_with_its_own_code(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _waiting_stages(rt)
        nul = 'a\0b'
        outcomes = (
            await rt.app.send_keyed(_echo, 'x', key=perennial.Once.forever(nul)),
            await rt.app.send(_echo, 'x', queue=perennial.Queue(nul, priority=1)),
            await rt.app.pause(run, reason=nul),
            await rt.app.queues.state(nul),
            await rt.app.feed.register(nul, start=perennial.FeedStart.NOW, max_lag=DAY),
        )
    for outcome in outcomes:
        match outcome:
            case (
                perennial.NotSent(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_HAS_NUL))
                | perennial.NotApplied(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_HAS_NUL))
                | perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_HAS_NUL))
                | perennial.ReaderNotRegistered(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_HAS_NUL))
            ):
                pass
            case _:
                pytest.fail(repr(outcome))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_run_list_of_an_empty_set_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        for run_filter in (
            perennial.RunFilter.open_task_runs(states=frozenset()),
            perennial.RunFilter.ended_task_runs(ends=frozenset()),
            perennial.RunFilter.open_workflow_runs(states=frozenset()),
            perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, ends=frozenset()),
            perennial.RunFilter.quarantined_workflow_runs(reasons=frozenset()),
        ):
            listed = await rt.app.ops.list_runs(run_filter, page_size=10)
            assert isinstance(listed, perennial.NotRead) and isinstance(listed.reason, perennial.InvalidCall), listed
            assert (listed.reason.code, listed.reason.field) == (perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'filter')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_time_of_a_list_or_a_fire_that_the_wire_does_not_hold_is_refused(db_url: str) -> None:
    late = datetime(9999, 1, 1, tzinfo=timezone.utc)
    naive = datetime(2026, 1, 1)
    async with await _open(db_url) as rt:
        for time, code in (
            (late, perennial.InvalidCallCode.DUE_TIME_OVER_MAXIMUM),
            (naive, perennial.InvalidCallCode.TIME_ZONE_MISSING),
        ):
            fired = await rt.app.schedules.fire('any', fire_time=time, reason='r')
            fires = await rt.app.schedules.fires('any', page_size=10, from_at=time)
            listed = await rt.app.ops.list_runs(perennial.RunFilter.open_task_runs(before=time), page_size=10)
            assert isinstance(fired, perennial.NotFired), fired
            assert isinstance(fires, perennial.NotRead), fires
            assert isinstance(listed, perennial.NotRead), listed
            for reason, field in ((fired.reason, 'fire_time'), (fires.reason, 'from_at'), (listed.reason, 'filter')):
                assert isinstance(reason, perennial.InvalidCall), reason
                assert (reason.code, reason.field) == (code, field)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_page_cursor_of_a_newer_perennial_is_refused_for_its_format_by_the_list_of_runs(db_url: str) -> None:
    open_runs = perennial.RunFilter.open_workflow_runs()
    async with await _open(db_url) as rt:
        for _ in range(2):
            _run = await _waiting_stages(rt)
        first = await rt.app.ops.list_runs(open_runs, page_size=1)
        assert isinstance(first, perennial.Found) and first.value.next_page is not None, first
        newer = _as_a_newer_perennial_writes_it(first.value.next_page)
        refused = await rt.app.ops.list_runs(open_runs, page_size=1, after=newer)
    match refused:
        case perennial.NotRead(reason=perennial.InvalidCall(code=perennial.InvalidCallCode.TEXT_FROM_NEWER_FORMAT)):
            pass
        case _:
            pytest.fail(repr(refused))
