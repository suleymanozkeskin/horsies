"""A length of time that is too long for the wire is refused by the call, never raised.

`timedelta.max` is the natural way to write "no limit" in Python. It has more microseconds than the wire can carry, so
each call that takes a length answers `InvalidCall(DURATION_OUT_OF_RANGE)` and names its argument.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import pytest

import perennial

_QUEUE = perennial.Queue('long_q', priority=1)
_PRICE = perennial.PublishedValue('long.price', int)


@perennial.task(
    'long_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    published=(_PRICE,),
)
async def _task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


@perennial.durable_function(
    'long_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _flow(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(number)


@dataclass(frozen=True)
class _TooLong:
    """A call with a length above the count of the wire, and the argument that its refusal must name."""

    call: Callable[[], object]
    argument: str


def _calls(app: perennial.Perennial) -> dict[str, _TooLong]:
    """Each call that takes a length of time, by name."""
    longest = timedelta.max
    task_run = _task.ref(perennial.TaskRunId(uuid.uuid4()))
    flow_run = _flow.ref(perennial.WorkflowRunId(uuid.uuid4()))
    position = perennial.FeedPosition('EVENT', 1, 9)
    return {
        'send delay': _TooLong(lambda: app.send(_task, 1, delay=longest), 'delay'),
        'send start_by': _TooLong(lambda: app.send(_task, 1, start_by=perennial.EveryAttempt(longest)), 'start_by'),
        'send key window': _TooLong(lambda: app.send_keyed(_task, 1, key=perennial.Once('k', keep=longest)), 'key.keep'),
        'start deadline': _TooLong(lambda: app.start(_flow, 1, deadline=longest), 'deadline'),
        'wait task': _TooLong(lambda: app.wait(task_run, max_wait=longest), 'max_wait'),
        'wait workflow': _TooLong(lambda: app.wait(flow_run, max_wait=longest), 'max_wait'),
        'wait_change': _TooLong(lambda: app.wait_change(flow_run, max_wait=longest), 'max_wait'),
        'wait_published': _TooLong(lambda: app.wait_published(task_run, _PRICE, max_wait=longest), 'max_wait'),
        'wait_output': _TooLong(lambda: app.wait_output(task_run, max_wait=longest), 'max_wait'),
        'request_end': _TooLong(lambda: app.request_end(flow_run, window=longest, reason='r'), 'window'),
        'feed.register': _TooLong(lambda: app.feed.register('r', start=perennial.FeedStart.NOW, max_lag=longest), 'max_lag'),
        'feed.acknowledge_and_read': _TooLong(lambda: app.feed.acknowledge_and_read('r', acknowledge_to=position, max_wait=longest), 'max_wait'),
        'schedules.create': _TooLong(
            lambda: app.schedules.create(
                's',
                _task,
                1,
                pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
                timezone=ZoneInfo('UTC'),
                catch_up=1,
                reason='r',
                start_within=longest,
            ),
            'start_within',
        ),
    }


@pytest.fixture(name='app', scope='module')
def open_app() -> Iterator[perennial.Perennial]:
    created = perennial.Perennial.create(
        perennial.Definitions(tasks=(_task,), workflows=(_flow,)),
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/never_answers'),
        give_up_after=timedelta(seconds=1),
    )
    assert isinstance(created, perennial.Ok), created
    with created.value as app:
        yield app


@pytest.mark.parametrize(
    'name',
    [
        'send delay', 'send start_by', 'send key window', 'start deadline', 'wait task', 'wait workflow', 'wait_change',
        'wait_published', 'wait_output', 'request_end', 'feed.register', 'feed.acknowledge_and_read', 'schedules.create',
    ],
)
def test_a_length_above_the_wire_count_is_refused_with_its_argument(app: perennial.Perennial, name: str) -> None:
    too_long = _calls(app)[name]
    # SAFETY: a refused call gives the `Not...` outcome of its verb, and each of them has `reason`
    refused = cast('Any', too_long.call()).reason
    assert isinstance(refused, perennial.InvalidCall), refused
    # SAFETY: the class check above leaves only the code of the reason unknown, and the compare below takes any code
    refused = cast('perennial.InvalidCall[perennial.InvalidCallCode]', refused)
    assert (refused.code, refused.field) == (perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, too_long.argument), refused
