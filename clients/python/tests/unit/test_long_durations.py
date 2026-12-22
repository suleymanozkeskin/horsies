"""A length of time that is too long for the wire is refused by the call, never raised.

`timedelta.max` is the natural way to write "no limit" in Python. It has more microseconds than the wire can carry, so
each call that takes a length answers `InvalidCall(DURATION_OUT_OF_RANGE)` and names its argument.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import pytest

import horsies

_QUEUE = horsies.Queue('long_q', priority=1)
_PRICE = horsies.PublishedValue('long.price', int)


@horsies.task(
    'long_task',
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    published=(_PRICE,),
)
async def _task(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(number)


@horsies.durable_function(
    'long_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(number)


def _calls(app: horsies.Horsies) -> dict[str, tuple[Callable[[], object], str]]:
    """Each call that takes a length of time, by name: the call and the argument that the refusal names."""
    longest = timedelta.max
    task_run = _task.ref(horsies.TaskRunId(uuid.uuid4()))
    flow_run = _flow.ref(horsies.WorkflowRunId(uuid.uuid4()))
    position = horsies.FeedPosition('EVENT', 1, 9)
    return {
        'send delay': (lambda: app.send(_task, 1, delay=longest), 'delay'),
        'send deadline': (lambda: app.send(_task, 1, deadline=horsies.Deadline.every_attempt(start_by=longest)), 'deadline'),
        'send key window': (lambda: app.send_keyed(_task, 1, key=horsies.Once('k', keep=longest)), 'key.keep'),
        'start deadline': (lambda: app.start(_flow, 1, deadline=longest), 'deadline'),
        'wait task': (lambda: app.wait(task_run, max_wait=longest), 'max_wait'),
        'wait workflow': (lambda: app.wait(flow_run, max_wait=longest), 'max_wait'),
        'wait_change': (lambda: app.wait_change(flow_run, max_wait=longest), 'max_wait'),
        'wait_published': (lambda: app.wait_published(task_run, _PRICE, max_wait=longest), 'max_wait'),
        'wait_output': (lambda: app.wait_output(task_run, max_wait=longest), 'max_wait'),
        'request_end': (lambda: app.request_end(flow_run, window=longest, reason='r'), 'window'),
        'feed.register': (lambda: app.feed.register('r', start=horsies.FeedStart.NOW, max_lag=longest), 'max_lag'),
        'feed.read': (lambda: app.feed.read('r', after=position, max_wait=longest), 'max_wait'),
        'schedules.create': (
            lambda: app.schedules.create(
                's',
                _task,
                1,
                pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
                timezone=ZoneInfo('UTC'),
                catch_up=1,
                reason='r',
                deadline_after=longest,
            ),
            'deadline_after',
        ),
    }


@pytest.fixture(name='app', scope='module')
def open_app() -> Any:
    created = horsies.Horsies.create(
        horsies.Definitions(tasks=(_task,), workflows=(_flow,)),
        database=horsies.Database(url='postgresql://postgres@127.0.0.1:1/never_answers'),
        give_up_after=timedelta(seconds=1),
    )
    assert isinstance(created, horsies.Ok), created
    with created.value as app:
        yield app


@pytest.mark.parametrize(
    'name',
    [
        'send delay', 'send deadline', 'send key window', 'start deadline', 'wait task', 'wait workflow', 'wait_change',
        'wait_published', 'wait_output', 'request_end', 'feed.register', 'feed.read', 'schedules.create',
    ],
)
def test_a_length_above_the_wire_count_is_refused_with_its_argument(app: horsies.Horsies, name: str) -> None:
    call, field = _calls(app)[name]
    # SAFETY: a refused call gives the `Not...` outcome of its verb, and each of them has `reason`
    refused = cast('Any', call()).reason
    assert isinstance(refused, horsies.InvalidCall), refused
    # SAFETY: the class check above leaves only the code of the reason unknown, and the compare below takes any code
    refused = cast('horsies.InvalidCall[horsies.InvalidCallCode]', refused)
    assert (refused.code, refused.field) == (horsies.InvalidCallCode.DURATION_OUT_OF_RANGE, field), refused
