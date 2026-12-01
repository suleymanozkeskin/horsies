"""The type contract at send, at return, in workflow wiring and at the receiver.

- `.send()` refuses a call that cannot run.
- A return that is not a `Result` (`Ok` or `Err`) is a named refusal, not an exception.
- `Annotated` metadata on the return type holds at run time.
- Wiring compares types only, at every depth.
- A receiver of `args_from` gets the type that it declares.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, ForwardRef, Literal, Optional
from unittest.mock import MagicMock, patch

import pytest
from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies import (
    AppConfig,
    Failed,
    Horsies,
    PostgresConfig,
    Succeeded,
    TaskError,
    TaskOutcome,
)
from horsies.core.codec.kwargs import (
    MissingKwargs,
    declared_outcome_ok_type,
    missing_required_kwargs,
)
from horsies.core.codec.signature_check import _DOCS_URL
from horsies.core.codec.typed import conform_to_target, encode_task_result
from horsies.core.codec.validation_errors import ValueValidationError
from horsies.core.errors import HorsiesErrorCode, TaskDefinitionError
from horsies.core.models.payload import PayloadPolicy
from horsies.core.models.task_send_types import TaskSendValidationFailed
from horsies.core.models.tasks import ContractCode, OperationalCode
from horsies.core.models.workflow import TaskNode, WorkflowContext, WorkflowSpec
from horsies.core.models.workflow.typing_utils import _is_ok_type_compatible
from horsies.core.task_decorator import create_task_wrapper
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Err, Ok, Result, is_err, is_ok
from horsies.core.worker import child_runner
from horsies.core.worker.task_loop import TaskLoop
from horsies.core.worker.child_frames import NoTraceCarrier
from horsies.core.worker.child_runner import RunTheTask
from horsies.core.worker.run_return import NotInWorkflow, StartedRunning
from tests.fixtures.run_return import wire_of

CLAIMED_AT = datetime(2026, 11, 10, 9, 0, tzinfo=timezone.utc)

Positive = Annotated[int, Field(gt=0)]
Upper = Annotated[str, AfterValidator(str.upper)]


def _mock_app() -> MagicMock:
    app = MagicMock()
    app.config.queue_mode.name = 'DEFAULT'
    app.config.resend_on_transient_error = False
    app.config.payload = PayloadPolicy()
    app.config.exception_mapper = {}
    app.config.default_unhandled_error_code = 'UNHANDLED_EXCEPTION'
    app.are_sends_suppressed.return_value = False
    app.validate_queue.return_value = 'default'
    return app


def _real_app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url='postgresql://user:password@localhost/unused',
            ),
        ),
    )


@pytest.mark.unit
class TestMissingRequiredKwargs:
    def test_a_missing_parameter_is_refused_with_nothing_sent(self) -> None:
        def charge(*, amount: int) -> Result[int, TaskError]:
            return Ok(amount)

        app = _mock_app()
        result = create_task_wrapper(charge, app, 'test.charge').send()

        assert is_err(result)
        assert isinstance(result.err_value, TaskSendValidationFailed)
        assert result.err_value.cause == NoCause()
        assert 'amount' in result.err_value.message
        app.get_broker.assert_not_called()

    def test_a_partial_call_is_refused(self) -> None:
        def charge(*, amount: int, currency: str) -> Result[int, TaskError]:
            return Ok(amount)

        app = _mock_app()
        result = create_task_wrapper(charge, app, 'test.charge').send(amount=1)

        assert is_err(result)
        assert 'currency' in result.err_value.message
        assert 'amount' not in result.err_value.message.split('[')[1]
        app.get_broker.assert_not_called()

    def test_a_parameter_with_a_default_may_be_omitted(self) -> None:
        def charge(*, amount: int = 1) -> Result[int, TaskError]:
            return Ok(amount)

        assert missing_required_kwargs(charge, ()) == MissingKwargs((), ())

    def test_a_required_workflow_ctx_needs_a_workflow(self) -> None:
        def step(*, workflow_context: WorkflowContext) -> Result[int, TaskError]:
            return Ok(1)

        app = _mock_app()
        result = create_task_wrapper(step, app, 'test.step').send()

        assert is_err(result)
        assert 'workflow_context' in result.err_value.message
        assert 'workflow node' in result.err_value.message
        app.get_broker.assert_not_called()

    def test_a_required_args_from_slot_needs_a_workflow(self) -> None:
        def step(
            *,
            value: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            return Ok(1)

        assert missing_required_kwargs(step, ()) == MissingKwargs((), ('value',))

    def test_an_optional_args_from_slot_may_be_omitted(self) -> None:
        def step(
            *,
            value: TaskOutcome[int, TaskError] | None = None,
        ) -> Result[int, TaskError]:
            return Ok(1)

        assert missing_required_kwargs(step, ()) == MissingKwargs((), ())

    def test_a_callable_with_no_hints_passes(self) -> None:
        assert missing_required_kwargs(lambda value: value, ()) == MissingKwargs((), ())


class _NotAResult:
    pass


@pytest.mark.unit
class TestReturnThatIsNotAResult:
    @pytest.mark.parametrize(
        ('returned', 'name'),
        [
            (5, 'int'),
            ('secret-marker', 'str'),
            ({'ok': 1}, 'dict'),
            (None, 'None'),
            (Ok, 'type'),
            (MagicMock(), 'MagicMock'),
        ],
        ids=['int', 'str', 'dict', 'none', 'the-class', 'mock'],
    )
    def test_each_wrong_return_is_a_named_refusal(
        self,
        returned: object,
        name: str,
    ) -> None:
        def task() -> Result[int, TaskError]:
            return returned  # type: ignore[return-value]

        result = create_task_wrapper(task, _mock_app(), 'test.task')()

        assert isinstance(result, Err)
        err = result.err_value
        assert err.code == ContractCode.RETURN_TYPE_MISMATCH
        assert err.data is not None
        assert err.data['variant'] == 'not_a_task_result'
        assert err.data['actual_type'] == name
        assert err.data['validation_errors'] == []
        assert err.data['validation_error_count'] == 0
        assert 'secret-marker' not in (err.message or '')

    def test_a_returned_task_error_names_its_code(self) -> None:
        def task() -> Result[int, TaskError]:
            return TaskError(code='RATE_LIMITED')  # type: ignore[return-value]

        result = create_task_wrapper(task, _mock_app(), 'test.task')()

        assert isinstance(result, Err)
        assert result.err_value.code == ContractCode.RETURN_TYPE_MISMATCH
        assert 'RATE_LIMITED' in (result.err_value.message or '')

    def test_a_copy_of_the_class_is_named_with_its_module(self) -> None:
        copy = type('Ok', (), {})

        def task() -> Result[int, TaskError]:
            return copy()  # type: ignore[return-value]

        result = create_task_wrapper(task, _mock_app(), 'test.task')()

        assert isinstance(result, Err)
        assert result.err_value.data is not None
        assert result.err_value.data['actual_type'] == f'{__name__}.Ok'

    def test_an_ok_subclass_passes(self) -> None:
        class Kept(Ok[int]):
            pass

        def task() -> Result[int, TaskError]:
            return Kept(1)

        result = create_task_wrapper(task, _mock_app(), 'test.task')()

        assert result == Ok(1)

    def test_an_exception_mapper_does_not_apply(self) -> None:
        app = _mock_app()
        app.config.exception_mapper = {AttributeError: 'MAPPED'}

        def task() -> Result[int, TaskError]:
            return 5  # type: ignore[return-value]

        result = create_task_wrapper(task, app, 'test.task')()

        assert isinstance(result, Err)
        assert result.err_value.code == ContractCode.RETURN_TYPE_MISMATCH

    def test_the_default_unhandled_code_does_not_apply(self) -> None:
        app = _mock_app()
        app.config.default_unhandled_error_code = 'MY_DEFAULT'

        def task() -> Result[int, TaskError]:
            return 5  # type: ignore[return-value]

        result = create_task_wrapper(task, app, 'test.task')()

        assert isinstance(result, Err)
        assert result.err_value.code == ContractCode.RETURN_TYPE_MISMATCH

    def test_an_exception_from_the_body_still_maps(self) -> None:
        app = _mock_app()
        app.config.exception_mapper = {ValueError: 'MAPPED'}

        def task() -> Result[int, TaskError]:
            raise ValueError('boom')

        result = create_task_wrapper(task, app, 'test.task')()

        assert isinstance(result, Err)
        assert result.err_value.code == 'MAPPED'

    def test_a_generator_function_is_refused_at_definition(self) -> None:
        def task() -> Result[int, TaskError]:
            yield 1  # type: ignore[misc]

        with pytest.raises(TaskDefinitionError) as refused:
            create_task_wrapper(task, _mock_app(), 'test.task')

        assert refused.value.code == HorsiesErrorCode.TASK_INVALID_RETURN_TYPE


class _KindA(BaseModel):
    kind: Literal['a']
    n: int


class _KindB(BaseModel):
    kind: Literal['b']
    n: int


_Tagged = Annotated[_KindA | _KindB, Field(discriminator='kind')]


@pytest.mark.unit
class TestAnnotatedReturn:
    def test_a_constraint_on_the_return_is_enforced(self) -> None:
        def task(*, n: int) -> Result[Positive, TaskError]:
            return Ok(n)

        wrapper = create_task_wrapper(task, _mock_app(), 'test.task')

        assert wrapper(n=5) == Ok(5)
        refused = wrapper(n=-1)
        assert isinstance(refused, Err)
        assert refused.err_value.code == ContractCode.RETURN_TYPE_MISMATCH

    def test_a_validator_on_the_return_runs(self) -> None:
        def task() -> Result[Upper, TaskError]:
            return Ok('abc')

        assert create_task_wrapper(task, _mock_app(), 'test.task')() == Ok('ABC')

    def test_the_ok_type_keeps_the_discriminator(self) -> None:
        def task() -> Result[_Tagged, TaskError]:
            return Ok(_KindA(kind='a', n=1))

        wrapper = create_task_wrapper(task, _mock_app(), 'test.task')

        assert wrapper.task_ok_type == _Tagged
        envelope = encode_task_result(wrapper(), wrapper.task_ok_type)
        assert envelope['ok'] == {'kind': 'a', 'n': 1}

    def test_annotated_around_result_stays_refused(self) -> None:
        def task() -> Annotated[Result[int, TaskError], 'note']:
            return Ok(1)

        with pytest.raises(TaskDefinitionError) as refused:
            create_task_wrapper(task, _mock_app(), 'test.task')

        assert refused.value.code == HorsiesErrorCode.TASK_INVALID_RETURN_TYPE


@pytest.mark.unit
class TestWiringCompare:
    @pytest.mark.parametrize(
        ('source', 'target'),
        [
            (Positive, int),
            (int, Positive),
            (list[Positive], list[int]),
            (dict[str, Positive], dict[str, int]),
            (Optional[Positive], Optional[int]),
            (tuple[Positive, ...], tuple[int, ...]),
            (_Tagged, _Tagged),
            (_Tagged, _KindA | _KindB),
            (int, Any),
            (int, Optional[int]),
        ],
    )
    def test_compatible_types(self, source: object, target: object) -> None:
        assert _is_ok_type_compatible(source, target) is True

    @pytest.mark.parametrize(
        ('source', 'target'),
        [
            (Positive, str),
            (list[Positive], list[str]),
            (bool, int),
            (bool, Positive),
            (bool, Optional[int]),
            (int, bool),
            (ForwardRef('NotDefinedAnywhere'), int),
        ],
    )
    def test_incompatible_types(self, source: object, target: object) -> None:
        assert _is_ok_type_compatible(source, target) is False

    def test_a_spec_accepts_a_constrained_source(self) -> None:
        app = _real_app()

        @app.task('wiring_source')
        def source() -> Result[Positive, TaskError]:
            return Ok(1)

        @app.task('wiring_target')
        def target(*, value: TaskOutcome[int, TaskError]) -> Result[int, TaskError]:
            return Ok(1)

        first = TaskNode(function=source)
        second = TaskNode(function=target, waits_for=[first], args_from={'value': first})

        spec = WorkflowSpec(name='wiring', nodes=[first, second])

        assert len(spec.nodes) == 2


class _Base(BaseModel):
    n: int


class _Sub(_Base):
    secret: str = 's'


class _Closed(BaseModel):
    model_config = ConfigDict(extra='forbid')
    n: int


class _ClosedSub(_Closed):
    secret: str = 's'


@pytest.mark.unit
class TestConformToTarget:
    def test_a_constraint_refuses_the_value(self) -> None:
        match conform_to_target(Succeeded(-1), Positive):
            case Err(err_value=refusal):
                assert isinstance(refusal, ValueValidationError)
                assert '-1' not in str(refusal)
            case Ok():
                pytest.fail('a value outside the constraint passed')

    def test_a_nested_constraint_refuses_the_value(self) -> None:
        assert is_err(conform_to_target(Succeeded([1, -1]), list[Positive]))

    def test_the_receiver_gets_the_transformed_value(self) -> None:
        result = conform_to_target(Succeeded('abc'), Upper)

        assert result == Ok(Succeeded('ABC'))

    def test_a_subclass_stays_a_subclass(self) -> None:
        match conform_to_target(Succeeded(_Sub(n=1, secret='keep')), _Base):
            case Ok(ok_value=Succeeded(value=value)):
                assert isinstance(value, _Sub)
            case other:
                pytest.fail(f'expected a succeeded outcome, got {other!r}')

    def test_a_forbid_target_takes_a_subclass_that_the_wiring_accepts(self) -> None:
        assert is_ok(conform_to_target(Succeeded(_ClosedSub(n=1)), _Closed))

    def test_validation_is_strict(self) -> None:
        assert is_err(conform_to_target(Succeeded('7'), int))

    def test_a_failed_outcome_passes_unchanged(self) -> None:
        failed: TaskOutcome[Any, TaskError] = Failed(
            TaskError(code='FAILED'),
        )

        result = conform_to_target(failed, Positive)

        assert is_ok(result)
        assert result.ok_value is failed


@pytest.mark.unit
class TestDeclaredOutcomeOkType:
    def test_it_keeps_annotated(self) -> None:
        def target(
            *,
            value: TaskOutcome[Positive, TaskError],
        ) -> Result[int, TaskError]:
            return Ok(1)

        assert declared_outcome_ok_type(target, 'value') == Positive

    def test_it_reads_through_none(self) -> None:
        def target(
            *,
            value: TaskOutcome[Positive, TaskError] | None = None,
        ) -> Result[int, TaskError]:
            return Ok(1)

        assert declared_outcome_ok_type(target, 'value') == Positive

    def test_a_plain_parameter_has_none(self) -> None:
        def target(*, value: int) -> Result[int, TaskError]:
            return Ok(value)

        assert declared_outcome_ok_type(target, 'value') is None


def _succeeded_value(outcome: TaskOutcome[Any, TaskError]) -> object:
    """The value of a succeeded `args_from` outcome; a failed one is a defect."""
    match outcome:
        case Succeeded(value=value):
            return value
        case Failed(error=error):
            raise AssertionError(f'the receiver got a failed outcome: {error!r}')


def _run_child(
    app: Horsies,
    task_name: str,
    source_name: str,
    inner: dict[str, Any],
) -> tuple[bool, str, str | None]:
    kwargs = {
        'x': {
            '__h_taskresult_envelope__': True,
            'source_task_name': source_name,
            'inner': inner,
        },
    }
    with (
        patch.object(
            child_runner,
            '_confirm_ownership_and_set_running',
            MagicMock(
                return_value=StartedRunning(
                    datetime(2026, 11, 17, 10, 0, 1, tzinfo=timezone.utc),
                    NotInWorkflow(),
                ),
            ),
        ),
        patch.object(child_runner, 'get_current_app', MagicMock(return_value=app)),
    ):
        return wire_of(
            child_runner._run_task_entry(
                task_name=task_name,
                input_json=json.dumps(kwargs),
                task_id=uuid.UUID(int=1),
                master_worker_id='worker',
                work=RunTheTask(),
                claimed_at=CLAIMED_AT,
                task_loop=TaskLoop(),
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            )
        )


@pytest.mark.unit
class TestReceiverOfArgsFrom:
    def _app(self, seen: list[object]) -> Horsies:
        app = _real_app()

        @app.task('source_int')
        def source_int() -> Result[int, TaskError]:
            return Ok(1)

        @app.task('source_str')
        def source_str() -> Result[str, TaskError]:
            return Ok('abc')

        @app.task('target_positive')
        def target_positive(
            *,
            x: TaskOutcome[Positive, TaskError],
        ) -> Result[int, TaskError]:
            seen.append(_succeeded_value(x))
            return Ok(1)

        @app.task('target_optional')
        def target_optional(
            *,
            x: TaskOutcome[Positive, TaskError] | None = None,
        ) -> Result[int, TaskError]:
            seen.append(_succeeded_value(x) if x is not None else None)
            return Ok(1)

        @app.task('target_upper')
        def target_upper(
            *,
            x: TaskOutcome[Upper, TaskError],
        ) -> Result[int, TaskError]:
            seen.append(_succeeded_value(x))
            return Ok(1)

        @app.task('target_same')
        def target_same(
            *,
            x: TaskOutcome[int, TaskError],
        ) -> Result[int, TaskError]:
            seen.append(_succeeded_value(x))
            return Ok(1)

        return app

    @pytest.mark.parametrize('target', ['target_positive', 'target_optional'])
    def test_a_value_outside_the_target_constraint_stops_the_body(
        self,
        target: str,
    ) -> None:
        seen: list[object] = []
        inner = encode_task_result(Ok(-1), int)

        _, payload, reason = _run_child(self._app(seen), target, 'source_int', inner)

        assert seen == []
        assert reason is None
        code = json.loads(payload)['err']['error_code']
        assert code == {
            '__builtin_task_code__': OperationalCode.WORKER_SERIALIZATION_ERROR.value,
        }

    def test_a_value_inside_the_constraint_runs(self) -> None:
        seen: list[object] = []
        inner = encode_task_result(Ok(5), int)

        _run_child(self._app(seen), 'target_positive', 'source_int', inner)

        assert seen == [5]

    def test_a_transforming_target_gets_the_transformed_value(self) -> None:
        seen: list[object] = []
        inner = encode_task_result(Ok('abc'), str)

        _run_child(self._app(seen), 'target_upper', 'source_str', inner)

        assert seen == ['ABC']

    def test_equal_types_run_no_second_validation(self) -> None:
        seen: list[object] = []
        inner = encode_task_result(Ok(5), int)

        with patch.object(child_runner, 'conform_to_target') as conform:
            _run_child(self._app(seen), 'target_same', 'source_int', inner)

        conform.assert_not_called()
        assert seen == [5]


@pytest.mark.unit
def test_the_docs_link_names_the_serialization_page() -> None:
    assert _DOCS_URL.endswith('/internals/serialization/')
