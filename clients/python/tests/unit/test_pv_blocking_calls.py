# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""A blocking call of the blocking app on a thread that runs an event loop: each call is a defect that names the
event loop, and nothing runs."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

import pytest

import perennial
from tests.flow_support import Num, ok_task

URL = 'postgresql://user:pw@db.example:1/app?connect_timeout=1'


def _app() -> perennial.Perennial:
    created = perennial.Perennial.create(perennial.Definitions(tasks=(ok_task,)), database=perennial.Database(url=URL))
    assert isinstance(created, perennial.Ok), created
    return created.value


def _missing_run() -> perennial.TaskRunRef[object, object, object]:
    return perennial.TaskRunRef.of_id(perennial.TaskRunId._from_uuid(uuid.uuid4()))  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it


_CALLS: list[Any] = [
    pytest.param(lambda app: app.send(ok_task, Num(n=1)), id='send'),
    pytest.param(lambda app: app.state(_missing_run()), id='state'),
    pytest.param(lambda app: app.ops.health(), id='ops-health'),
    pytest.param(lambda app: app.ops.check_live(), id='ops-check-live'),
    pytest.param(lambda app: app.queues.state('default'), id='queues-state'),
    pytest.param(lambda app: app.close(), id='close'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('call', _CALLS)
async def test_a_blocking_call_on_a_thread_that_runs_an_event_loop_is_a_defect_that_names_the_event_loop(
    call: Callable[[perennial.Perennial], object],
) -> None:
    app = _app()
    # guarantee: S16
    with pytest.raises(perennial.PerennialDefect, match='a blocking client call was made on a thread that runs an event loop'):
        call(app)


@pytest.mark.parametrize(
    ('blocking_form', 'async_form'),
    [
        pytest.param(perennial.Perennial.send, perennial.AsyncPerennial.send, id='send'),
        pytest.param(perennial.Perennial.send_keyed, perennial.AsyncPerennial.send_keyed, id='send_keyed'),
        pytest.param(perennial.Perennial.start, perennial.AsyncPerennial.start, id='start'),
        pytest.param(perennial.Perennial.start_keyed, perennial.AsyncPerennial.start_keyed, id='start_keyed'),
        pytest.param(perennial.Perennial.cancel, perennial.AsyncPerennial.cancel, id='cancel'),
        pytest.param(perennial.Perennial.pause, perennial.AsyncPerennial.pause, id='pause'),
        pytest.param(perennial.Perennial.resume, perennial.AsyncPerennial.resume, id='resume'),
    ],
)
def test_the_blocking_form_of_a_call_has_the_same_arguments_and_defaults_as_the_async_form(
    blocking_form: Callable[..., object], async_form: Callable[..., object]
) -> None:
    import inspect

    blocking = inspect.signature(blocking_form).parameters
    asynchronous = inspect.signature(async_form).parameters
    assert [(p.name, p.kind, p.default) for p in blocking.values()] == [
        (p.name, p.kind, p.default) for p in asynchronous.values()
    ]
