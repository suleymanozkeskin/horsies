"""A key text that UTF-8 cannot encode is refused as an `InvalidCall`; the call never raises `UnicodeEncodeError`.

A text with a lone surrogate has no bytes and no size, so it is not a size refusal: `TEXT_NOT_UTF8` answers it (its own
cause, its own code), and `field` names the argument.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from collections.abc import Callable
from types import SimpleNamespace
from datetime import timedelta
from typing import Any, cast

import pytest

import horsies
from horsies.core import wire_sends

_BAD = 'key-\ud800'
_QUEUE = horsies.Queue('kt_q', priority=1)


@horsies.task(
    'kt_task',
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _task(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(number)


@horsies.durable_function(
    'kt_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=_QUEUE,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(number)


def _once(text: str) -> horsies.Once:
    return horsies.Once(text, keep=timedelta(minutes=1))


# SAFETY: the builders answer a call tuple or an `InvalidCall`; the helper checks that the answer is the refusal
def _refusal(built: object, field: str) -> None:
    assert isinstance(built, horsies.InvalidCall), built
    # SAFETY: the refusal is an `InvalidCall` whose code the test narrows to the text refusal code
    refusal = cast('horsies.InvalidCall[horsies.InvalidCallCode]', built)
    assert refusal.code is horsies.InvalidCallCode.TEXT_NOT_UTF8
    assert refusal.field == field


def test_a_send_key_that_utf8_cannot_encode_is_refused() -> None:
    built = wire_sends.build_send_task_call(
        _task, 1, key=_once(_BAD), deadline=None, delay=None, priority=None, retention=None, queue=None
    )
    _refusal(built, 'key')


def test_a_start_key_that_utf8_cannot_encode_is_refused() -> None:
    built = wire_sends.build_start_workflow_call(
        _flow, 1, key=_once(_BAD), deadline=None, delay=None, priority=None, retention=None
    )
    _refusal(built, 'key')


def test_a_send_batch_item_key_that_utf8_cannot_encode_is_refused() -> None:
    items: list[Any] = [horsies.KeyedSendItem(1, key=_once(_BAD))]
    _refusal(wire_sends.build_send_batch_call(_task, items), 'items')


def test_a_start_batch_item_key_that_utf8_cannot_encode_is_refused() -> None:
    items: list[Any] = [horsies.KeyedStartItem(1, key=_once(_BAD))]
    _refusal(wire_sends.build_start_batch_call(_flow, items), 'items')


@pytest.mark.parametrize('field', ['match_key', 'dedup_key'])
def test_a_signal_key_that_utf8_cannot_encode_is_refused(field: str) -> None:
    @horsies.signal('kt_signal', buffer_limit=4)
    @dataclass
    class Ping(horsies.Signal):
        number: int = 0

    run: Any = None  # the key check comes before the run is read
    keys: dict[str, str | None] = {'match_key': None, 'dedup_key': None, field: _BAD}
    built = wire_sends.build_signal_call(run, Ping(), match_key=keys['match_key'], dedup_key=keys['dedup_key'])
    _refusal(built, field)


def test_a_key_that_utf8_can_encode_is_not_refused() -> None:
    built = wire_sends.build_send_task_call(
        _task, 1, key=_once('café-ключ-🔑'), deadline=None, delay=None, priority=None, retention=None, queue=None
    )
    assert isinstance(built, tuple)


# --- the families that go through the app, the caller transaction and the durable context ----------------------------


def _unreachable_app() -> horsies.Horsies:
    created = horsies.Horsies.create(
        horsies.Definitions(tasks=(_task,), workflows=(_flow,)),
        database=horsies.Database(url='postgresql://postgres@127.0.0.1:1/never_answers'),
        give_up_after=timedelta(seconds=1),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def _a_task_run_ref() -> horsies.AnyTaskRunRef:
    # SAFETY: `_from_uuid` is the private constructor of a run id; a test has no public way to make a run id of a run that never existed
    return _task.ref(horsies.TaskRunId._from_uuid(uuid.uuid4()))  # pyright: ignore[reportPrivateUsage]


def test_a_rerun_key_or_reason_that_utf8_cannot_encode_is_refused_with_not_rerun() -> None:
    with _unreachable_app() as app:
        keyed = app.rerun_keyed(_a_task_run_ref(), reason='again', key=_once(_BAD))
        reasoned = app.rerun(_a_task_run_ref(), reason=_BAD)
    for outcome, field in ((keyed, 'key'), (reasoned, 'reason')):
        assert isinstance(outcome, horsies.NotRerun), outcome
        _refusal(outcome.reason, field)


def test_a_run_for_key_key_that_utf8_cannot_encode_is_refused_with_not_read() -> None:
    with _unreachable_app() as app:
        outcome = app.run_for_key(_task, _BAD)
    assert isinstance(outcome, horsies.NotRead), outcome
    _refusal(outcome.reason, 'key')


def test_the_caller_transaction_builders_refuse_a_key_that_utf8_cannot_encode() -> None:
    items: list[Any] = [horsies.KeyedSendItem(1, key=_once(_BAD))]
    _refusal(
        wire_sends.build_send_in_caller_call(
            None, _task, 1, key=_once(_BAD), deadline=None, delay=None, priority=None, retention=None, queue=None
        ),
        'key',
    )
    _refusal(wire_sends.build_send_batch_in_caller_call(None, _task, items), 'items')
    _refusal(
        wire_sends.build_start_in_caller_call(
            None, _flow, 1, key=_once(_BAD), deadline=None, delay=None, priority=None, retention=None
        ),
        'key',
    )
    _refusal(wire_sends.build_rerun_in_caller_call(None, _a_task_run_ref(), reason='again', key=_once(_BAD)), 'key')


def test_the_durable_context_refuses_a_key_that_utf8_cannot_encode() -> None:
    from horsies.core.durable import DurableContextEngine

    core: Any = SimpleNamespace(origin={'kind': 'SENT_BY_CALLER'}, root_origin={'kind': 'SENT_BY_CALLER'})
    engine = DurableContextEngine(core, 'kt_flow')
    _refusal(engine.encode_send(_task, 1, _once(_BAD), None, None, None, None, None), 'key')
    _refusal(engine.encode_start(_flow, 1, _once(_BAD), None, None, None, None), 'key')

    @horsies.signal('kt_ctx_signal', buffer_limit=4)
    @dataclass
    class Ping(horsies.Signal):
        number: int = 0

    # SAFETY: the run is `None` on purpose: the text refusal answers before `prepare_signal` reads the run
    _refusal(engine.prepare_signal(None, Ping(), _BAD, None), 'match_key')  # type: ignore[arg-type]
    # SAFETY: the run is `None` on purpose: the text refusal answers before `prepare_signal` reads the run
    _refusal(engine.prepare_signal(None, Ping(), None, _BAD), 'dedup_key')  # type: ignore[arg-type]
    _refusal(engine.encode_signal_or_start(_flow, 1, Ping(), _once(_BAD), None, None), 'key')


# --- a name or a reason text on the app sub-surfaces -------------------------------------------------------------------


def _name_calls(app: horsies.Horsies) -> list[tuple[str, Callable[[], object], type, str]]:
    """Each call that takes a name (and a reason): the call, the outcome class of its refusal and the refused field."""
    from datetime import datetime, timezone

    # SAFETY: `_from_parts` is the private constructor of a feed position; a test has no public way to make one from fixed parts
    position = horsies.FeedPosition._from_parts('EVENT', 1, 9)  # pyright: ignore[reportPrivateUsage]
    return [
        ('schedules.remove', lambda: app.schedules.remove(_BAD, reason='r'), horsies.NotApplied, 'name'),
        ('schedules.pause reason', lambda: app.schedules.pause('ok', reason=_BAD), horsies.NotApplied, 'reason'),
        ('schedules.resume', lambda: app.schedules.resume(_BAD, reason='r'), horsies.NotApplied, 'name'),
        (
            'schedules.fire',
            lambda: app.schedules.fire(_BAD, fire_time=datetime(2026, 1, 1, tzinfo=timezone.utc), reason='r'),
            horsies.NotFired,
            'name',
        ),
        ('schedules.state', lambda: app.schedules.state(_BAD), horsies.NotRead, 'name'),
        ('schedules.fires', lambda: app.schedules.fires(_BAD, page_size=5), horsies.NotRead, 'name'),
        ('queues.state', lambda: app.queues.state(_BAD), horsies.NotRead, 'name'),
        ('queues.pause', lambda: app.queues.pause(_BAD, reason='r'), horsies.NotApplied, 'name'),
        ('queues.resume', lambda: app.queues.resume(_BAD, reason='r'), horsies.NotApplied, 'name'),
        ('limits.set_max_open', lambda: app.limits.set_max_open(_BAD, max_open=3, reason='r'), horsies.NotApplied, 'name'),
        ('limits.state', lambda: app.limits.state(_BAD), horsies.NotRead, 'name'),
        ('limits.list_runs', lambda: app.limits.list_runs(_BAD, page_size=5), horsies.NotRead, 'name'),
        ('feed.unregister', lambda: app.feed.unregister(_BAD), horsies.NotRemoved, 'name'),
        ('ops.registered_workflow', lambda: app.ops.registered_workflow(_BAD), horsies.NotRead, 'name'),
        ('feed.read', lambda: app.feed.read(_BAD, after=position, max_wait=timedelta(seconds=1)), horsies.NotRead, 'name'),
    ]


def test_a_name_or_reason_that_utf8_cannot_encode_is_refused_by_every_call_that_takes_one() -> None:
    with _unreachable_app() as app:
        calls = _name_calls(app)
        assert len(calls) >= 14
        for label, call, failure, field in calls:
            outcome = call()
            assert isinstance(outcome, failure), (label, outcome)
            # SAFETY: each refusal class in the table carries its `reason`; the test reads it as the `InvalidCall` of the UTF-8 refusal
            reason = cast('Any', outcome).reason
            _refusal(reason, field)


def test_the_schedule_create_and_change_refuse_a_name_that_utf8_cannot_encode() -> None:
    from zoneinfo import ZoneInfo

    with _unreachable_app() as app:
        for call, failure in ((app.schedules.create, horsies.NotCreated), (app.schedules.change, horsies.NotApplied)):
            outcome = call(
                _BAD,
                _task,
                1,
                pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
                timezone=ZoneInfo('UTC'),
                catch_up=1,
                reason='r',
            )
            assert isinstance(outcome, failure), outcome
            _refusal(outcome.reason, 'name')


def test_the_feed_register_refuses_a_name_that_utf8_cannot_encode() -> None:
    with _unreachable_app() as app:
        outcome = app.feed.register(_BAD, start=horsies.FeedStart.NOW, max_lag=timedelta(minutes=5))
    assert isinstance(outcome, horsies.NotRegistered), outcome
    _refusal(outcome.reason, 'name')


def test_a_limit_runs_key_text_that_utf8_cannot_encode_is_refused() -> None:
    with _unreachable_app() as app:
        outcome = app.limits.list_runs('ok', key=_BAD, page_size=5)
    assert isinstance(outcome, horsies.NotRead), outcome
    _refusal(outcome.reason, 'key')
