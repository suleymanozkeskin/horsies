# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false, reportUnknownParameterType=false
"""Declared error codes and the checks that `create` runs on them, the retry code rules, the text of a code, the notice
handlers of `ops.on_notice`, and the frozen state values."""

import dataclasses
import functools
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import cast

import pytest

import perennial
from tests.flow_support import FlowError, Num, ok_task

SECONDS = timedelta(seconds=1)
URL = 'postgresql://user:pw@db.example/app'


def _error_class(code: object) -> type[perennial.Error]:  # SAFETY: the cases give a code of any type (text, `None`, a number); the declaration refuses all but text
    class Declared(perennial.Error, code=code):  # pyright: ignore[reportArgumentType, reportGeneralTypeIssues]  # SAFETY: the cases give a code that is no text (`None`, a number), to see the refusal of the check
        reason: str

    return Declared


def _task_declaring(name: str, error: object, retry: perennial.Retry | None = None) -> perennial.AnyTask:  # SAFETY: `error` is a declared error class or a union of them, a Python type expression that the standard library has no type for
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=retry if retry is not None else perennial.Retry.none(),
        retention=perennial.Retention.days(7),
    )
    async def declaring(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, error]:  # pyright: ignore[reportInvalidTypeForm, reportReturnType]  # SAFETY: the declared error class arrives as a variable, which is no type form; the annotation uses it as the error type of the result
        _ = attempt
        return perennial.Ok(value.n)

    return declaring


def _create(*tasks: perennial.AnyTask) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(perennial.Definitions(tasks=tuple(tasks)), database=perennial.Database(url=URL))


def _problems(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[perennial.CheckProblemCode, str, str]]:
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    return [(p.code, p.subject.text, p.detail) for p in created.error.problems]


# --- the text of a declared code -----------------------------------------------------------------------------------


@pytest.mark.parametrize('code', ['OK_CODE', 'A', 'A' * 64, 'RATE_LIMITED', 'HTTP2_FAILED'])
def test_a_declared_code_of_capital_letters_digits_and_underscores_up_to_64_bytes_is_accepted(code: str) -> None:
    assert isinstance(_create(_task_declaring('pu_code_ok', _error_class(code))), perennial.Ok)


@pytest.mark.parametrize(
    ('code', 'phrase'),
    [
        pytest.param('rate_limited', 'first byte is not one', id='lower-case'),
        pytest.param('1ABC', 'first byte is not one', id='digit-first'),
        pytest.param('_RATE', 'first byte is not one', id='underscore-first'),
        pytest.param('RateLimitError', 'byte at offset 1', id='camel-case'),
        pytest.param('RATE-LIMITED', 'byte at offset 4', id='hyphen'),
        pytest.param('ÄÖ', 'first byte is not one', id='not-ascii'),
        pytest.param('', 'must not be empty', id='empty'),
        pytest.param('A' * 65, 'at most 64 bytes; the text has 65', id='65-bytes'),
    ],
)
def test_a_declared_code_outside_the_code_text_rule_is_one_refusal_that_names_the_code_and_the_rule(
    code: str, phrase: str
) -> None:
    (problem,) = _problems(_create(_task_declaring('pu_code_bad', _error_class(code))))
    assert problem[0] is perennial.CheckProblemCode.ERROR_CODE_TEXT_INVALID
    assert problem[1] == f'error code {code}'
    assert phrase in problem[2], problem


@pytest.mark.parametrize('code', ['TASK_TIMEOUT', 'UNHANDLED_EXCEPTION', 'WORKFLOW_STOPPED', 'COMPLETED', 'LOST_REPLY', 'TRANSIENT_ERROR'])
def test_a_declared_code_that_is_a_built_in_or_reserved_name_is_refused_as_reserved_naming_the_code(code: str) -> None:
    (problem,) = _problems(_create(_task_declaring('pu_code_reserved', _error_class(code))))
    assert problem[0] is perennial.CheckProblemCode.ERROR_CODE_RESERVED
    assert problem[1] == f'error code {code}'
    assert code in problem[2]


def test_the_refused_codes_of_several_tasks_come_in_one_invalid_config_and_a_good_code_adds_nothing() -> None:
    tasks = [
        _task_declaring('pu_many_1', _error_class('bad one')),
        _task_declaring('pu_many_2', _error_class('TASK_TIMEOUT')),
        _task_declaring('pu_many_3', _error_class('CODE_Z')),
    ]
    problems = _problems(_create(*tasks))
    assert [code for code, _, _ in problems] == [
        perennial.CheckProblemCode.ERROR_CODE_TEXT_INVALID,
        perennial.CheckProblemCode.ERROR_CODE_RESERVED,
    ]


def test_a_task_with_two_declared_errors_that_are_both_refused_lists_both() -> None:
    error = _error_class('bad one') | _error_class('TASK_TIMEOUT')
    problems = _problems(_create(_task_declaring('pu_two_bad', error)))
    assert {code for code, _, _ in problems} == {
        perennial.CheckProblemCode.ERROR_CODE_TEXT_INVALID,
        perennial.CheckProblemCode.ERROR_CODE_RESERVED,
    }


@pytest.mark.parametrize('code', [None, 7])
def test_a_declared_error_whose_code_is_not_text_is_refused(code: object) -> None:  # SAFETY: the parametrized cases give a code of any type: `None` and a number
    created = _create(_task_declaring('pu_code_type', _error_class(code)))
    assert isinstance(created, perennial.Err), created


# --- the retry codes -----------------------------------------------------------------------------------------------


class _CodeA(perennial.Error, code='PU_CODE_A'):
    detail: str


def test_a_retry_code_that_the_task_does_not_declare_is_refused_naming_the_code() -> None:
    retry = perennial.Retry.fixed(max_attempts=2, delay=SECONDS, on=(FlowError,))
    (problem,) = _problems(_create(_task_declaring('pu_retry_undeclared', _CodeA, retry)))
    assert problem[0] is perennial.CheckProblemCode.RETRY_CODE_NOT_DECLARED_BY_TASK
    assert problem[1] == 'task pu_retry_undeclared'
    assert '`FLOW_ERROR` is not an error code that the task declares' in problem[2]


def test_a_retry_code_that_is_named_twice_is_refused_naming_the_code() -> None:
    retry = perennial.Retry.fixed(max_attempts=2, delay=SECONDS, on=(_CodeA, _CodeA))
    (problem,) = _problems(_create(_task_declaring('pu_retry_twice', _CodeA, retry)))
    assert problem[0] is perennial.CheckProblemCode.RETRY_CODE_NAMED_TWICE
    assert '`PU_CODE_A` is in the retry codes twice' in problem[2]


def test_a_retry_on_a_declared_error_and_on_a_built_in_code_is_accepted() -> None:
    retry = perennial.Retry.fixed(
        max_attempts=2, delay=SECONDS, on=(_CodeA, perennial.BuiltInCode.TASK_TIMEOUT)
    )
    assert isinstance(_create(_task_declaring('pu_retry_ok', _CodeA, retry)), perennial.Ok)


# --- the text of a code -------------------------------------------------------------------------------------------


def test_a_code_prints_as_its_text_and_equals_that_text() -> None:
    assert str(perennial.BuiltInCode.UNHANDLED_EXCEPTION) == 'UNHANDLED_EXCEPTION'
    assert f'{perennial.BuiltInCode.TASK_TIMEOUT}' == 'TASK_TIMEOUT'
    assert perennial.BuiltInCode.UNHANDLED_EXCEPTION == 'UNHANDLED_EXCEPTION'
    assert str(perennial.InvalidCallCode.INPUT_REFUSED) == 'INPUT_REFUSED'
    assert str(perennial.RetryCondition.LATER) == 'LATER'


# --- the notice handlers --------------------------------------------------------------------------------------------


def _app(*, with_worker: bool) -> perennial.AsyncPerennial:
    worker = perennial.Worker('w', isolated=perennial.IsolatedProcesses(count=1)) if with_worker else None
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,)), database=perennial.Database(url=URL), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def test_32_notice_handlers_are_accepted_and_the_33rd_is_a_defect_that_names_the_most() -> None:
    app = _app(with_worker=True)
    for _ in range(32):
        app.ops.on_notice(lambda event: None)
    with pytest.raises(perennial.PerennialDefect, match='at most 32 notice handlers'):
        app.ops.on_notice(lambda event: None)


def test_a_notice_handler_on_an_app_with_no_worker_is_a_defect_that_names_the_worker() -> None:
    app = _app(with_worker=False)
    with pytest.raises(perennial.PerennialDefect, match='requires a Worker'):
        app.ops.on_notice(lambda event: None)


class _Recorder:
    def __init__(self) -> None:
        self.events: list[object] = []

    def record(self, event: object) -> None:  # SAFETY: the notice handler takes the event as the app passes it: the test records it
        self.events.append(event)


def test_a_function_a_bound_method_and_a_lambda_are_each_accepted_as_a_notice_handler() -> None:
    app = _app(with_worker=True)

    def plain(event: object) -> None:  # SAFETY: the notice handler takes the event as the app passes it: the test records it
        _ = event

    app.ops.on_notice(plain)
    app.ops.on_notice(_Recorder().record)
    app.ops.on_notice(lambda event: None)


def test_a_notice_handler_that_is_not_callable_is_refused_at_registration() -> None:
    app = _app(with_worker=True)
    with pytest.raises(perennial.PerennialDefect):
        app.ops.on_notice(5)  # pyright: ignore[reportArgumentType]  # SAFETY: a number is no notice handler: the test passes it on purpose


async def _async_handler(event: object) -> None:  # SAFETY: the notice handler takes the event as the app passes it
    _ = event


def _generator_handler(event: object) -> Iterator[object]:  # SAFETY: the notice handler takes the event as the app passes it
    yield event


class _AsyncCallable:
    async def __call__(self, event: object) -> None:  # SAFETY: the notice handler takes the event as the app passes it
        _ = event


@pytest.mark.parametrize(
    'handler',
    [_async_handler, functools.partial(_async_handler), _generator_handler, _AsyncCallable()],
    ids=['async_def', 'partial_of_an_async_def', 'generator', 'object_with_an_async_call'],
)
@pytest.mark.parametrize('app_class', [perennial.AsyncPerennial, perennial.Perennial])
def test_a_notice_handler_that_runs_nothing_when_it_is_called_is_refused_at_registration(
    handler: Callable[[object], object], app_class: type[perennial.AsyncPerennial | perennial.Perennial]
) -> None:
    created = app_class.create(
        perennial.Definitions(tasks=(ok_task,)),
        database=perennial.Database(url=URL),
        worker=perennial.Worker('w', isolated=perennial.IsolatedProcesses(count=1)),
    )
    assert isinstance(created, perennial.Ok), created
    given = cast('Callable[[perennial.FeedEvent], None]', handler)  # SAFETY: the type of `on_notice` refuses these handlers: the test passes them on purpose
    with pytest.raises(perennial.PerennialDefect, match='give a `def` function'):
        created.value.ops.on_notice(given)


# --- state values are frozen ----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    'cls',
    [
        perennial.TaskRunFacts,
        perennial.WorkflowRunFacts,
        perennial.WorkerFacts,
        perennial.WorkerWithoutSnapshot,
        perennial.HealthReport,
        perennial.AttemptOpen,
        perennial.AttemptEnded,
        perennial.StepOpen,
        perennial.StepEnded,
        perennial.ScheduleState,
        perennial.QueueState,
    ],
    ids=lambda cls: cls.__name__,
)
def test_a_state_or_fact_value_of_the_api_is_a_frozen_dataclass(cls: type[object]) -> None:
    assert dataclasses.is_dataclass(cls)
    assert cls.__dataclass_params__.frozen is True  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: `@dataclass` sets `__dataclass_params__` on the class; the stub of `DataclassInstance` does not declare it
