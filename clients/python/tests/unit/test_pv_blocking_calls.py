# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""A blocking call of the blocking app on a thread that runs an event loop: each call is a defect that names the
event loop, and nothing runs."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

import pytest

import horsies
from tests.flow_support import Num, ok_task

URL = 'postgresql://user:pw@db.example:1/app?connect_timeout=1'


def _app() -> Any:
    created = horsies.Horsies.create(horsies.Definitions(tasks=(ok_task,)), database=horsies.Database(url=URL))
    assert isinstance(created, horsies.Ok), created
    return created.value


def _missing_run() -> Any:
    return horsies.TaskRunRef.of_id(horsies.TaskRunId._from_uuid(uuid.uuid4()))  # pyright: ignore[reportPrivateUsage]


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
    call: Callable[[Any], Any],
) -> None:
    app = _app()
    with pytest.raises(horsies.HorsiesDefect, match='a blocking client call was made on a thread that runs an event loop'):
        call(app)


@pytest.mark.parametrize('name', ['send', 'send_keyed', 'start', 'start_keyed', 'cancel', 'pause', 'resume'])
def test_the_blocking_form_of_a_call_has_the_same_arguments_and_defaults_as_the_async_form(name: str) -> None:
    import inspect

    blocking = inspect.signature(getattr(horsies.Horsies, name)).parameters
    asynchronous = inspect.signature(getattr(horsies.AsyncHorsies, name)).parameters
    assert [(p.name, p.kind, p.default) for p in blocking.values()] == [
        (p.name, p.kind, p.default) for p in asynchronous.values()
    ]
