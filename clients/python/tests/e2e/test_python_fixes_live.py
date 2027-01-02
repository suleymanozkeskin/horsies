# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the Python client fixes: a record with a `ClassVar` crosses the wire on every execution
mode, a stored input that does not read ends the run without a part of the stored value in the failure, a send with a
refused argument writes nothing and the next send runs, and the web UI under a mount routes by segment."""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import signal
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Any, Never, cast

import psycopg
import pytest

import perennial
from tests.e2e import python_fix_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _send_ready,
    _start_ready,
    _wait_for_live_worker,
)
from tests.integration.test_pt_web_shell import asgi_get
from tests.ss_support import uuid_of

LOCATOR = 'tests.e2e.python_fix_apps:fix_app'
WAIT = timedelta(seconds=30)
MARKER = 'secretMARKER'
JSON_HEADER = b'\x00'

TASKS = [
    pytest.param(apps.order_async, id='shared-async'),
    pytest.param(apps.order_thread, id='shared-thread'),
    pytest.param(apps.order_isolated, id='isolated'),
]

# A stored input per read of the codec: the stored order is good except for the one member that is changed.
BAD_MEMBERS = [
    pytest.param('mode', MARKER, id='literal'),
    pytest.param('count', MARKER, id='optional-int'),
    pytest.param('day', MARKER, id='date'),
    pytest.param('color', MARKER, id='enum'),
    pytest.param('line', {'quantity': MARKER}, id='nested-model'),
]


async def _wait_for_id_ranges_ahead(app: perennial.AsyncPerennial, *, timeout_s: float = 15.0) -> None:
    """Wait until the `FUTURE_ID_RANGES` check of `app.ops.health()` passes.

    A worker is visible in `ops.health()` before its boot pass has opened the id ranges of a fresh database (it
    registers first, opens the ranges next). The pass opens, for each registered retention class, the range of the
    current leaf and the three leaves ahead. A call whose id lies in a range that is not open yet is refused: a send
    with the transient `ID_RANGE_NOT_OPEN`, a hand fire with `ID_RANGE_CLOSED`. The check passes while no retention
    class is registered. A worker registers its classes before it is visible, so call this after
    `_wait_for_live_worker`."""
    deadline = time.monotonic() + timeout_s
    last_seen: object = None
    while time.monotonic() < deadline:
        res = await app.ops.health()
        if isinstance(res, perennial.Found):
            checks = [c for c in res.value.checks if c.name is perennial.HealthCheckName.FUTURE_ID_RANGES]
            if len(checks) == 1 and checks[0].status is perennial.HealthCheckStatus.PASSING:
                return
            last_seen = checks
        else:
            last_seen = res
        await asyncio.sleep(0.05)
    raise AssertionError(f'the id ranges were not open within {timeout_s}s: {last_seen}')


async def _pause(app: perennial.AsyncPerennial) -> None:
    # guarantee: S2
    assert isinstance(await app.queues.pause(apps.HOLD_QUEUE.name, reason='hold'), perennial.Applied)


async def _resume(app: perennial.AsyncPerennial) -> None:
    # guarantee: S15
    assert isinstance(await app.queues.resume(apps.HOLD_QUEUE.name, reason='go'), perennial.Applied)


def _store_input(db_url: str, run: perennial.AnyTaskRunRef, stored: dict[str, object]) -> None:  # SAFETY: the stored input is a JSON object with members of any type that the test writes into the table
    with psycopg.connect(db_url, autocommit=True) as connection:
        connection.execute(
            'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
            (JSON_HEADER + json.dumps(stored, separators=(',', ':')).encode(), uuid_of(run)),
        )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', TASKS)
async def test_a_record_with_a_class_var_is_sent_and_read_on_each_execution_mode(
    db_url: str, task: perennial.Task[apps.Order, str, Never]
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, task, apps.order_of(3))
            # guarantee: H10
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=WAIT)
    # guarantee: X4
    assert isinstance(ended, perennial.Completed), ended
    # guarantee: K5
    assert ended.value.startswith('order:2:')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', TASKS)
@pytest.mark.parametrize(('member', 'bad'), BAD_MEMBERS)
async def test_a_stored_input_that_does_not_read_ends_the_run_on_a_live_worker_and_the_failure_names_no_part_of_it(
    db_url: str, task: perennial.Task[apps.Order, str, Never], member: str, bad: object  # SAFETY: `bad` is the value of the member that the stored input holds in place of a valid one, of any type
) -> None:
    good = {'mode': 'a', 'count': 3, 'day': '2026-01-01', 'color': 'red', 'line': {'quantity': 2}}
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            await _pause(app)
            sent = await _send_ready(app, task, apps.order_of(3))
            assert isinstance(sent, perennial.Sent), sent
            _store_input(db_url, sent.run, {**good, member: bad})
            await _resume(app)
            ended = await app.wait(sent.run, max_wait=WAIT)
            neighbour = await _send_ready(app, task, apps.order_of(4))
            assert isinstance(neighbour, perennial.Sent), neighbour
            neighbour_end = await app.wait(neighbour.run, max_wait=WAIT)
    assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.BuiltInFailure), ended
    assert ended.reason.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE
    assert ended.reason.detail is not None
    assert MARKER not in ended.reason.detail and MARKER not in repr(ended), ended
    assert isinstance(neighbour_end, perennial.Completed), neighbour_end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_send_with_an_argument_that_the_wire_cannot_hold_writes_nothing_and_the_next_send_runs(db_url: str) -> None:
    refused_arguments: list[tuple[dict[str, Any], perennial.InvalidCallCode]] = [  # SAFETY: the arguments of the call are keyword arguments of different types; each case holds one that the wire cannot hold
        ({'delay': datetime(2030, 1, 1)}, perennial.InvalidCallCode.TIME_ZONE_MISSING),
        ({'start_by': perennial.FirstAttempt(datetime(2030, 1, 1))}, perennial.InvalidCallCode.TIME_ZONE_MISSING),
        ({'delay': timedelta(microseconds=2**63)}, perennial.InvalidCallCode.DURATION_OUT_OF_RANGE),
    ]
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            for arguments, code in refused_arguments:
                refused = await app.send(apps.echo, apps.Echo(text='x'), **arguments)
                assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
                assert refused.reason.code is code, refused.reason
            keyed = await app.send_keyed(apps.echo, apps.Echo(text='x'), key=perennial.Once('\ud800', keep=timedelta(days=1)))
            assert isinstance(keyed, perennial.NotSent) and isinstance(keyed.reason, perennial.InvalidCall), keyed
            listed = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=10)
            ended_before = await app.ops.list_runs(perennial.RunFilter.ended_task_runs(), page_size=10)
            assert isinstance(listed, perennial.Found) and listed.value.items == (), listed
            assert isinstance(ended_before, perennial.Found) and ended_before.value.items == (), ended_before
            sent = await _send_ready(app, apps.echo, apps.Echo(text='after'))
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=WAIT)
    assert ended == perennial.Completed('after')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_web_ui_under_a_mount_lists_the_runs_of_a_live_worker_and_routes_by_segment(db_url: str) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, apps.echo, apps.Echo(text='listed'))
            assert isinstance(sent, perennial.Sent), sent
            assert await app.wait(sent.run, max_wait=WAIT) == perennial.Completed('listed')
            web = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
            under, under_headers, under_body = await asgi_get(web, '/mon/api/tasks', root_path='/mon')
            beside, beside_headers, _ = await asgi_get(web, '/monapi/tasks', root_path='/mon')
            slash, _, slash_body = await asgi_get(web, '/api/tasks/a/b', raw_path=b'/api/tasks/a%2Fb')
    assert under == 200 and under_headers['content-type'].startswith('application/json'), under_body[:200]
    assert beside == 200 and beside_headers['content-type'].startswith('text/html')
    assert slash == 400 and json.loads(slash_body)['code'] == 'INVALID_INPUT', slash_body


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_shared_async_task_that_ends_at_its_timeout_does_not_run_on_and_frees_its_seat(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    marker = tmp_path / 'late.txt'
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            slow = await _send_ready(app, apps.slow_async, apps.MarkerPath(path=str(marker)))
            assert isinstance(slow, perennial.Sent), slow
            ended = await app.wait(slow.run, max_wait=WAIT)
            assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.BuiltInFailure), ended
            assert ended.reason.code is perennial.BuiltInCode.TASK_TIMEOUT
            nxt = await _send_ready(app, apps.echo, apps.Echo(text='next'))
            assert isinstance(nxt, perennial.Sent), nxt
            assert await app.wait(nxt.run, max_wait=timedelta(seconds=10)) == perennial.Completed('next')
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not marker.exists():
                await asyncio.sleep(0.1)
    assert not marker.exists(), 'the body of a task that ended at its timeout ran on'


RETURNS_THAT_DO_NOT_FIT = [
    pytest.param(
        apps.wrong_type_async,
        'the return value does not fit the declared type: expected int, got str',
        id='wrong-type-shared-async',
    ),
    pytest.param(
        apps.wrong_type_thread,
        'the return value does not fit the declared type: expected int, got str',
        id='wrong-type-shared-thread',
    ),
    pytest.param(
        apps.wrong_type_isolated,
        'the return value does not fit the declared type: expected int, got str',
        id='wrong-type-isolated',
    ),
    pytest.param(apps.nan_async, None, id='nan-shared-async'),
    pytest.param(apps.nan_thread, None, id='nan-shared-thread'),
    pytest.param(apps.nan_isolated, None, id='nan-isolated'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('task', 'detail'), RETURNS_THAT_DO_NOT_FIT)
async def test_a_return_of_another_type_and_one_with_no_stored_form_end_with_their_codes_on_a_live_worker(
    db_url: str,
    task: perennial.Task[apps.Echo, int, Never] | perennial.Task[apps.Echo, float, Never],
    detail: str | None,
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, task, apps.Echo(text='x'))
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=WAIT)
            neighbour = await _send_ready(app, apps.echo, apps.Echo(text='next'))
            assert isinstance(neighbour, perennial.Sent), neighbour
            neighbour_end = await app.wait(neighbour.run, max_wait=WAIT)
    assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.BuiltInFailure), ended
    assert ended.reason.code is (
        perennial.BuiltInCode.RETURN_VALUE_NOT_STORABLE if detail is None else perennial.BuiltInCode.RETURN_TYPE_MISMATCH
    ), ended
    if detail is not None:
        # guarantee: K14
        assert ended.reason.detail == detail, f'detail of the wrong return type: {ended.reason.detail}'
    assert neighbour_end == perennial.Completed('next')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_hand_fire_or_a_fire_history_window_with_no_time_zone_is_refused_and_a_fire_with_one_runs(
    db_url: str,
) -> None:
    naive = datetime(2030, 1, 1)
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            created = await app.schedules.create(
                'fix_hourly',
                apps.echo,
                apps.Echo(text='scheduled'),
                pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
                timezone=ZoneInfo('UTC'),
                catch_up=1,
                reason='test',
            )
            assert isinstance(created, perennial.ScheduleCreated), created
            await _wait_for_id_ranges_ahead(app)
            refused_fire = await app.schedules.fire('fix_hourly', fire_time=naive, reason='manual')
            refused_window_start = await app.schedules.fires('fix_hourly', page_size=10, from_at=naive)
            refused_window_end = await app.schedules.fires('fix_hourly', page_size=10, to_at=naive)
            before = await app.schedules.fires('fix_hourly', page_size=10)
            fired = await app.schedules.fire('fix_hourly', fire_time=created.first_fire_at, reason='manual')
            assert isinstance(fired, perennial.Fired), fired
            after = await app.schedules.fires('fix_hourly', page_size=10)
    for refused, expected in (
        (refused_fire, perennial.NotFired),
        (refused_window_start, perennial.NotRead),
        (refused_window_end, perennial.NotRead),
    ):
        assert isinstance(refused, expected) and isinstance(refused.reason, perennial.InvalidCall), refused
        assert refused.reason.code is perennial.InvalidCallCode.TIME_ZONE_MISSING, refused.reason
    assert isinstance(before, perennial.Found) and before.value.items == (), before
    assert isinstance(after, perennial.Found) and len(after.value.items) == 1, after


TICKET_TASKS = [
    pytest.param(apps.ticket_async, id='shared-async'),
    pytest.param(apps.ticket_thread, id='shared-thread'),
    pytest.param(apps.ticket_isolated, id='isolated'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', TICKET_TASKS)
async def test_a_send_of_a_typed_dict_with_a_key_its_type_does_not_name_is_refused_with_the_path_and_writes_nothing(
    db_url: str, task: perennial.Task[apps.Ticket, str, Never]
) -> None:
    extra = cast('Any', {'seat': 3, 'note': 'extra'})  # SAFETY: a dict with a key that the `TypedDict` of the input does not name, on purpose
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            refused = await app.send(task, extra)
            listed = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=10)
            ended_before = await app.ops.list_runs(perennial.RunFilter.ended_task_runs(), page_size=10)
            sent = await _send_ready(app, task, apps.ticket_of(4))
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=WAIT)
    # guarantee: K4
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), f'refusal of the member that the type does not name: {refused}'
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    # The text names the place of the member and not its name, which is a part of the value.
    assert '[entry 1]: the member is not named by its type' in refused.reason.detail, refused.reason.detail
    assert 'note' not in refused.reason.detail, refused.reason.detail
    assert isinstance(listed, perennial.Found) and listed.value.items == (), listed
    assert isinstance(ended_before, perennial.Found) and ended_before.value.items == (), ended_before
    assert ended == perennial.Completed('seat:4'), ended


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', TASKS)
async def test_a_send_of_a_record_with_a_member_its_type_does_not_name_is_refused_with_the_path_and_writes_nothing(
    db_url: str, task: perennial.Task[apps.Order, str, Never]
) -> None:
    order = apps.order_of(3)
    object.__setattr__(order.line, 'note', 'extra')
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            refused = await app.send(task, order)
            listed = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=10)
            ended_before = await app.ops.list_runs(perennial.RunFilter.ended_task_runs(), page_size=10)
            sent = await _send_ready(app, task, apps.order_of(4))
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=WAIT)
    # guarantee: K4
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert 'line[entry 1]: the member is not named by its type' in refused.reason.detail, refused.reason.detail
    assert 'note' not in refused.reason.detail, refused.reason.detail
    assert isinstance(listed, perennial.Found) and listed.value.items == (), listed
    assert isinstance(ended_before, perennial.Found) and ended_before.value.items == (), ended_before
    assert isinstance(ended, perennial.Completed), ended


INTERRUPT_TASKS = [
    pytest.param(apps.interrupt_async, id='shared-async'),
    pytest.param(apps.interrupt_thread, id='shared-thread'),
    pytest.param(apps.interrupt_isolated, id='isolated'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', INTERRUPT_TASKS)
async def test_a_body_that_raises_keyboard_interrupt_ends_unhandled_exception_naming_the_type_and_the_next_run_completes(
    db_url: str, task: perennial.Task[apps.Echo, str, Never]
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, task, apps.Echo(text='stop'))
            assert isinstance(sent, perennial.Sent), sent
            interrupted = await app.wait(sent.run, max_wait=WAIT)
            neighbour = await _send_ready(app, apps.order_async, apps.order_of(1))
            assert isinstance(neighbour, perennial.Sent), neighbour
            neighbour_end = await app.wait(neighbour.run, max_wait=WAIT)
    assert isinstance(interrupted, perennial.NotCompleted) and isinstance(interrupted.reason, perennial.BuiltInFailure), interrupted
    failure = interrupted.reason
    assert failure.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION
    assert failure.detail is not None and failure.detail.startswith('KeyboardInterrupt'), failure.detail
    assert isinstance(neighbour_end, perennial.Completed), neighbour_end


async def _wait_for_lines(path: pathlib.Path, count: int, *, within_s: float) -> None:
    deadline = time.monotonic() + within_s
    while time.monotonic() < deadline:
        if path.exists() and len(path.read_text().splitlines()) >= count:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f'{path} has fewer than {count} lines after {within_s} s')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctrl_c_to_the_process_group_drains_the_running_work_of_every_execution_mode_and_the_worker_exits_zero(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    markers = {task: tmp_path / f'{task.name}.txt' for task in (apps.drain_async, apps.drain_thread, apps.drain_isolated)}
    async with _running_worker(LOCATOR, db_url, own_process_group=True) as worker:
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            runs = []
            for task, marker in markers.items():
                sent = await _send_ready(app, task, apps.MarkerPath(path=str(marker)))
                assert isinstance(sent, perennial.Sent), sent
                runs.append(sent.run)
            for marker in markers.values():
                await _wait_for_lines(marker, 1, within_s=30)
            os.killpg(worker.pid, signal.SIGINT)
            deadline = time.monotonic() + 30
            while worker.poll() is None and time.monotonic() < deadline:
                await asyncio.sleep(0.1)
            exit_code = worker.poll()
            ends = [await app.wait(run, max_wait=WAIT) for run in runs]
    assert exit_code == 0, exit_code
    assert ends == [perennial.Completed('finished')] * 3, ends


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_durable_body_that_raises_keyboard_interrupt_quarantines_its_run_naming_the_type_and_the_worker_goes_on(
    db_url: str,
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, apps.interrupt_flow, 'stop')
            assert isinstance(started, perennial.Started), started
            quarantine = None
            deadline = time.monotonic() + 30
            while quarantine is None and time.monotonic() < deadline:
                state = await app.state(started.run)
                if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunQuarantined):
                    quarantine = state.value.state.quarantine
                await asyncio.sleep(0.2)
            neighbour = await _start_ready(app, apps.plain_flow, 'next')
            assert isinstance(neighbour, perennial.Started), neighbour
            neighbour_end = await app.wait(neighbour.run, max_wait=WAIT)
    assert quarantine is not None, 'the run did not reach a quarantine'
    assert 'KeyboardInterrupt' in quarantine.detail, quarantine
    assert neighbour_end == perennial.Completed('next'), neighbour_end
