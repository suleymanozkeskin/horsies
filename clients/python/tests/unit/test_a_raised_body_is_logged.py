"""A body that raises gives one ERROR record with the traceback in the log of the process that ran it. No core runs: each
body is wrapped as the bridge calls it."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import uuid
from collections.abc import Callable
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel

import horsies
from horsies.core.compile import compile_app_code, wrap_database_step_body, wrap_task_body
from horsies.core.durable import wrap_async_durable_body, wrap_blocking_durable_body
from horsies.core.exception_text import exception_report

_TASK_RUN = uuid.UUID(int=1)
_WORKFLOW_RUN = uuid.UUID(int=2)
_LINE_OF_THE_APP = "raise ValueError(f'no order {number}')"


class _Order(BaseModel):
    count: int


def _find(number: int) -> int:
    raise ValueError(f'no order {number}')


# SAFETY: the body takes its attempt, its transaction or its context, and does not read it.
def _find_order(_context: object, number: int) -> horsies.Ok[int]:
    return horsies.Ok(_find(number))


# SAFETY: the body takes its attempt, its transaction or its context, and does not read it.
async def _find_order_async(_context: object, number: int) -> horsies.Ok[int]:
    return horsies.Ok(_find(number))


# SAFETY: a `SimpleNamespace` with the members that the wrap of a body reads stands in for the real object.
def _definition(body: Callable[..., object]) -> SimpleNamespace:
    return SimpleNamespace(name='find_order', _body=body, _input_type=int, _ok_type=int)


# SAFETY: a `SimpleNamespace` with the members that the wrap of a body reads stands in for the real object.
def _attempt(*, task_run_id: str | None = str(_TASK_RUN)) -> SimpleNamespace:
    return SimpleNamespace(
        task_run_id=task_run_id,
        task_name='find_order',
        attempt=2,
        max_attempts=3,
        operation_key='k',
        workflow_run_id=None,
        worker_id=1,
        retention_class_id=1,
        fencing_token=1,
        origin={'kind': 'SENT_BY_CALLER'},
        root_origin={'kind': 'SENT_BY_CALLER'},
        enter_end_path=lambda: 'ENTERED',
        end_stop_waits=lambda: None,
    )


# SAFETY: a `SimpleNamespace` with the members that the wrap of a body reads stands in for the real object.
def _context(*, is_replay_test: bool = False) -> SimpleNamespace:
    return SimpleNamespace(
        workflow_run_id=str(_WORKFLOW_RUN),
        is_replay_test=is_replay_test,
        input_bytes=b'7',
        origin={'kind': 'SENT_BY_CALLER'},
        root_origin={'kind': 'SENT_BY_CALLER'},
    )


def _task(body: Callable[..., object]) -> object:
    definition: Any = _definition(body)
    runner, is_blocking = wrap_task_body(definition)
    return runner(_attempt(), b'7') if is_blocking else asyncio.run(runner(_attempt(), b'7'))


def _database_step(body: Callable[..., object]) -> object:
    definition: Any = _definition(body)
    step = SimpleNamespace()
    runner, is_blocking = wrap_database_step_body(definition)
    return runner(step, b'7') if is_blocking else asyncio.run(runner(step, b'7'))


def _durable(body: Callable[..., object]) -> object:
    definition: Any = _definition(body)
    context: Any = _context()
    if inspect.iscoroutinefunction(body):
        return asyncio.run(wrap_async_durable_body(definition, stored_value_limit=1_000)(context))
    return wrap_blocking_durable_body(definition, stored_value_limit=1_000)(context)


_RUN_TEXT = horsies.TaskRunId(_TASK_RUN).to_text()
_WORKFLOW_TEXT = horsies.WorkflowRunId(_WORKFLOW_RUN).to_text()
_TASK_SUBJECT = f"the body of the task 'find_order' (task run {_RUN_TEXT}, attempt 2)"
_TASK_FIELDS = {'task_run_id': _RUN_TEXT, 'attempt': 2}
_DURABLE_FIELDS = {'workflow_run_id': _WORKFLOW_TEXT}
_FIELDS = ('task_run_id', 'attempt', 'workflow_run_id')
_STEP_SUBJECT = "the body of the database step task 'find_order'"
_DURABLE_SUBJECT = f"the body of the durable function 'find_order' (workflow run {_WORKFLOW_TEXT})"


@pytest.mark.parametrize(
    ('run', 'body', 'subject', 'fields'),
    [
        pytest.param(_task, _find_order, _TASK_SUBJECT, _TASK_FIELDS, id='blocking_task'),
        pytest.param(_task, _find_order_async, _TASK_SUBJECT, _TASK_FIELDS, id='async_task'),
        pytest.param(_database_step, _find_order, _STEP_SUBJECT, {}, id='blocking_database_step'),
        pytest.param(_database_step, _find_order_async, _STEP_SUBJECT, {}, id='async_database_step'),
        pytest.param(_durable, _find_order, _DURABLE_SUBJECT, _DURABLE_FIELDS, id='blocking_durable'),
        pytest.param(_durable, _find_order_async, _DURABLE_SUBJECT, _DURABLE_FIELDS, id='async_durable'),
    ],
)
def test_a_body_that_raises_gives_one_error_record_with_the_line_that_raised(
    run: Callable[[Callable[..., object]], object], body: Callable[..., object], subject: str, fields: dict[str, str | int], caplog: pytest.LogCaptureFixture
) -> None:
    run(body)
    (record,) = caplog.records
    assert (record.levelno, record.name) == (logging.ERROR, 'horsies.worker')
    first, *lines = record.getMessage().splitlines()
    assert first == f'{subject} raised ValueError'
    assert lines[0] == 'Traceback (most recent call last):'
    assert lines[-1] == 'ValueError: no order 7'
    assert _LINE_OF_THE_APP in record.getMessage()
    assert {name: value for name, value in vars(record).items() if name in _FIELDS} == fields
    # The wrap of the body is a frame of horsies: a user cannot repair it.
    assert 'compile.py' not in record.getMessage() and 'durable.py' not in record.getMessage()


def test_a_durable_body_that_raises_in_a_replay_test_gives_its_end_and_no_record(caplog: pytest.LogCaptureFixture) -> None:
    context: Any = _context(is_replay_test=True)
    blocking: Any = _definition(_find_order)
    end = wrap_blocking_durable_body(blocking, stored_value_limit=1_000)(context)
    not_blocking: Any = _definition(_find_order_async)
    end_async = asyncio.run(wrap_async_durable_body(not_blocking, stored_value_limit=1_000)(context))
    assert end == end_async == {'kind': 'RAISED', 'error_type': 'ValueError', 'message': 'no order 7'}
    assert caplog.records == []


def test_a_body_that_returns_gives_no_record(caplog: pytest.LogCaptureFixture) -> None:
    # SAFETY: the body does not read its attempt.
    def body(attempt: object, number: int) -> horsies.Ok[int]:
        _ = attempt
        return horsies.Ok(number)

    _task(body)
    assert caplog.records == []


def test_an_attempt_that_the_core_gives_no_run_is_named_by_its_task(caplog: pytest.LogCaptureFixture) -> None:
    definition: Any = _definition(_find_order)
    wrap_task_body(definition)[0](_attempt(task_run_id=None), b'7')
    (record,) = caplog.records
    assert record.getMessage().startswith("the body of the task 'find_order' raised HorsiesDefect")


def test_a_graph_builder_that_raises_gives_one_error_record(caplog: pytest.LogCaptureFixture) -> None:
    @horsies.graph('orders', version=1, execution=horsies.Execution.SHARED, check_inputs=(1,), deadline=timedelta(hours=1), retention=horsies.Retention.days(7))
    def orders(g: horsies.GraphBuilder, number: int) -> horsies.GraphEnd[int]:
        _ = g
        raise ValueError(f'no graph {number}')

    code: Any = compile_app_code(horsies.Definitions(workflows=(orders,)))
    builder = code['workflows']['graphs'][0]['builder']
    origin = {'kind': 'SENT_BY_CALLER'}
    with pytest.raises(ValueError, match='no graph 7'):
        builder('orders', 1, json.dumps(7).encode(), origin, origin)
    (record,) = caplog.records
    assert record.getMessage().startswith("the builder of the graph 'orders' raised ValueError\nTraceback")
    assert record.getMessage().endswith('ValueError: no graph 7')


def _read_order(text: str) -> None:
    _Order.model_validate({'count': text})


def _raised(raises: Callable[[], None]) -> str:
    try:
        raises()
    except Exception as error:
        return exception_report(error)
    raise AssertionError('nothing was raised')


def test_a_report_has_the_exceptions_that_led_to_the_last_one() -> None:
    def cause() -> None:
        try:
            _find(1)
        except ValueError as error:
            raise KeyError('order') from error

    def context() -> None:
        try:
            _find(1)
        except ValueError:
            raise KeyError('order')  # noqa: B904 -- the exception with no named cause is what the test needs

    def no_context() -> None:
        try:
            _find(1)
        except ValueError:
            raise KeyError('order') from None

    by_cause, by_context, alone = _raised(cause), _raised(context), _raised(no_context)
    assert 'direct cause of the following' in by_cause and 'During handling of the above' in by_context
    for text in (by_cause, by_context):
        assert text.index('ValueError: no order 1') < text.index("KeyError: 'order'")
    assert 'ValueError' not in alone and alone.endswith("KeyError: 'order'")


def test_a_report_has_the_members_of_an_exception_group() -> None:
    def group() -> None:
        failures: list[Exception] = []
        for number in (1, 2):
            try:
                _find(number)
            except ValueError as error:
                failures.append(error)
        raise ExceptionGroup('two lookups failed', failures)

    text = _raised(group)
    assert 'ExceptionGroup: two lookups failed (2 sub-exceptions)' in text
    assert '--- exception 1 of 2 ---' in text and '  ValueError: no order 1' in text and '  ValueError: no order 2' in text


def test_a_report_stops_at_ten_groups_inside_each_other() -> None:
    error: Exception = ValueError('the innermost')
    for depth in range(12):
        members: list[Exception] = [error]
        error = ExceptionGroup(f'level {depth}', members)
    text = exception_report(error)
    assert 'the innermost' not in text and '(1 exceptions of this group are not shown)' in text


def test_a_report_holds_no_value_that_a_model_refused() -> None:
    def refused() -> None:
        try:
            _read_order('-'.join(('secret', 'marker', '77')))
        except ValueError as error:
            raise ExceptionGroup('the order is wrong', [error]) from error

    text = _raised(refused)
    assert text.count('ValidationError: validation failed: count: ') == 2
    assert 'secret-marker-77' not in text
