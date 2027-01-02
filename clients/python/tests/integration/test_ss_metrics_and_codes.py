# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The fleet series of the web `/metrics` route per declared queue, the reads of the operator surface when the database
does not answer, nested records in a task input, and the closed code families."""

from __future__ import annotations

import enum
import inspect
from collections.abc import MutableMapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pydantic
import pytest

import perennial
from perennial import _codes, _reasons
from tests.flow_support import FlowError, Num, open_runtime, run_idle
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP
from tests.task_support import WEEK, shared_task

UNREACHABLE_URL = 'postgresql://postgres@127.0.0.1:1/perennial_closed?connect_timeout=1'
ALPHA = perennial.Queue('alpha', priority=5)


@shared_task('ss8_default_queue', retention=WEEK)
async def _on_default(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss8_alpha_queue', queue=ALPHA, retention=WEEK)
async def _on_alpha(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


class Inner(pydantic.BaseModel):
    count: int
    flag: bool
    items: list[int]
    nothing: int | None
    mapping: dict[str, list[int]]


class Wrapper(pydantic.BaseModel):
    name: str
    inner: Inner


@dataclass(frozen=True)
class WrapperSeen:
    name: str
    count_is_int: bool
    flag_is_bool: bool
    items: list[int]
    nothing_is_none: bool
    mapping: dict[str, list[int]]
    inner_is_model: bool


@shared_task('ss8_wrapper', retention=WEEK)
async def _wrapper(attempt: perennial.AsyncAttempt, value: Wrapper) -> perennial.TaskResult[WrapperSeen]:
    _ = attempt
    inner = value.inner
    return perennial.Ok(
        WrapperSeen(
            name=value.name,
            count_is_int=type(inner.count) is int,
            flag_is_bool=type(inner.flag) is bool,
            items=inner.items,
            nothing_is_none=inner.nothing is None,
            mapping=inner.mapping,
            inner_is_model=isinstance(inner, Inner),  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: the checker sees the isinstance as always true; the test records the class that the decoder gave
        )
    )


# --- the fleet series per declared queue -----------------------------------------------------------------------


async def _get_metrics(asgi: perennial.AsgiApp) -> str:
    status = 0
    chunks: list[bytes] = []
    sent = False

    async def receive() -> dict[str, Any]:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
        nonlocal sent
        first, sent = not sent, True
        return {'type': 'http.request', 'body': b'', 'more_body': not first}

    async def send(message: MutableMapping[str, Any]) -> None:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
        nonlocal status
        if message['type'] == 'http.response.start':
            status = int(message['status'])
        elif message['type'] == 'http.response.body':
            chunks.append(bytes(message.get('body', b'')))

    scope = {
        'type': 'http',
        'method': 'GET',
        'path': '/metrics',
        'raw_path': b'/metrics',
        'query_string': b'',
        'headers': [(b'host', b'localhost')],
        'root_path': '',
        'scheme': 'http',
        'server': ('test', 80),
        'client': ('test', 1),
        'http_version': '1.1',
    }
    await asgi(scope, receive, send)
    assert status == 200, status
    return b''.join(chunks).decode()


def _queues_of(metrics: str) -> set[str]:
    names: set[str] = set()
    for line in metrics.splitlines():
        if line.startswith('perennial_queue_tasks{'):
            names.add(line.split('queue="', 1)[1].split('"', 1)[0])
    return names


async def _queue_names_of_the_fleet_series(db_url: str, definitions: perennial.Definitions) -> set[str]:
    created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        return _queues_of(await _get_metrics(app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_fleet_series_name_the_queues_that_the_registered_tasks_use_the_default_queue_alone_and_then_each_declared_queue(
    db_url: str,
) -> None:
    only_default = perennial.Definitions(tasks=(_on_default,))
    with_alpha = perennial.Definitions(tasks=(_on_default, _on_alpha))
    runtime = await open_runtime(only_default, db_url)
    async with runtime:
        plain = await _queue_names_of_the_fleet_series(db_url, only_default)
    runtime = await open_runtime(with_alpha, db_url)
    async with runtime:
        custom = await _queue_names_of_the_fleet_series(db_url, with_alpha)
    assert plain == {'default'}
    assert custom == {'default', 'alpha'}


# --- the reads of the operator surface when the database does not answer ----------------------------------------


def _reason_of(answer: object) -> object:  # SAFETY: the answers of five different reads, each of its own outcome type
    """The reason of a failed read: the read answers it inside `NotRead` or `NotChecked`, or as the reason itself."""
    return answer.reason if isinstance(answer, perennial.NotRead | perennial.NotChecked) else answer


@pytest.mark.integration
@pytest.mark.asyncio
async def test_every_read_of_the_operator_surface_through_an_app_whose_database_does_not_answer_keeps_the_cause_and_can_be_tried_later() -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(_on_default,)),
        database=perennial.Database(url=UNREACHABLE_URL),
        give_up_after=CLOSED_PORT_GIVE_UP,
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        answers = {
            'health': await app.ops.health(),
            'list_runs': await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=5),
            'database_time': await app.ops.database_time(),
            'check_live': await app.ops.check_live(),
            'queue_state': await app.queues.state('default'),
        }
    reasons = {name: _reason_of(answer) for name, answer in answers.items()}
    transient: list[perennial.TransientError] = []
    for name, reason in reasons.items():
        assert isinstance(reason, perennial.TransientError), (name, answers[name])
        transient.append(reason)
        assert reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, name
        assert reason.retry is perennial.RetryCondition.LATER, name
        assert 'could not open a connection' in reason.detail, (name, reason.detail)
    details = {reason.detail for reason in transient}
    assert len(details) == 1, 'every read gives the same cause text'


# --- nested records in a task input ----------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_pydantic_input_with_a_nested_model_keeps_its_int_its_bool_its_list_its_null_and_its_nested_lists(
    db_url: str,
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=(_wrapper,)), db_url)
    async with runtime:
        value = Wrapper(
            name='w', inner=Inner(count=7, flag=True, items=[1, 2, 3], nothing=None, mapping={'a': [1], 'b': []})
        )
        sent = await runtime.app.send(_wrapper, value)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        end = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        stored = await runtime.app.input(sent.run)
    assert end == perennial.Completed(
        WrapperSeen(
            name='w',
            count_is_int=True,
            flag_is_bool=True,
            items=[1, 2, 3],
            nothing_is_none=True,
            mapping={'a': [1], 'b': []},
            inner_is_model=True,
        )
    )
    assert stored == perennial.Found(value)


# --- the closed code families ---------------------------------------------------------------------------------


def _code_families() -> dict[str, type[enum.Enum]]:
    found: dict[str, type[enum.Enum]] = {}
    for module in (_codes, _reasons):
        for name, member in inspect.getmembers(module, inspect.isclass):
            if issubclass(member, enum.StrEnum) and member.__module__ == module.__name__ and name.endswith('Code'):
                found[name] = member
    return found


def test_the_four_built_in_families_share_no_code_text() -> None:
    families = {
        'BuiltInCode': perennial.BuiltInCode,
        'TransientCode': perennial.TransientCode,
        'DeployCode': perennial.DeployCode,
        'InvalidCallCode': perennial.InvalidCallCode,
    }
    seen: dict[str, str] = {}
    shared: dict[str, tuple[str, str]] = {}
    for name, family in families.items():
        for member in family:
            if member.value in seen:
                shared[member.value] = (seen[member.value], name)
            seen[member.value] = name
    assert shared == {}
    assert len(_code_families()) >= 4

