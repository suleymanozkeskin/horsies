"""The send error variants: one per code, redacted, and each cause shape.

``TaskSendError`` is a union with one frozen variant per
``TaskSendErrorCode`` member. A variant's repr hides the payload, the
message and the cause. ``TaskSendValidationFailed`` and
``TaskSendEnqueueFailed`` hold the exception, or ``NoCause()`` when a check
found the failure.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, get_args
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from tests.union_members import union_members
from horsies.core.telemetry.send_telemetry import NO_SEND_TELEMETRY
from horsies.core.brokers.result_types import (
    DatabaseEnqueueFailed,
    DatabaseOperationError,
)
from horsies.core.codec.validation_errors import ValueValidationError
from horsies.core.errors import HorsiesErrorCode, HorsiesError
from horsies.core.models.payload import PayloadPolicy
from horsies.core.models.task_send_types import (
    TaskSendAsyncContext,
    TaskSendEnqueueFailed,
    TaskSendError,
    TaskSendErrorCode,
    TaskSendIdempotencyKeyConflict,
    TaskSendPayload,
    TaskSendPayloadMismatch,
    TaskSendPayloadTooLarge,
    TaskSendReleaseLineMigrationFailed,
    TaskSendReleaseLineNewer,
    TaskSendReleaseLineNotYetAdvanced,
    TaskSendReleaseLineSuperseded,
    TaskSendResendable,
    TaskSendSuppressed,
    TaskSendValidationFailed,
)
from horsies.core.models.tasks import TaskError
from horsies.core.task_decorator import create_task_wrapper
from horsies.core.types.error_detail import NoCause
from horsies.core.types.result import Err, Ok, Result, is_err

PAYLOAD_MARKER = 'kwargs-marker-41c2'
TASK_ID = UUID('0198c0de-0000-7000-8000-000000000001')
OWNER_TASK_ID = UUID('0198c0de-0000-7000-8000-000000000002')
MESSAGE_MARKER = 'message-marker-41c2'
CAUSE_MARKER = 'cause-marker-41c2'


def _payload() -> TaskSendPayload:
    return TaskSendPayload(
        task_name='test.good_fn',
        queue='default',
        priority=100,
        input_json=f'{{"secret": "{PAYLOAD_MARKER}"}}',
        sent_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        good_until=None,
        enqueue_delay_seconds=None,
        task_options=None,
    )


def _every_variant() -> list[TaskSendError]:
    payload = _payload()
    message = f'failed: {MESSAGE_MARKER}'
    cause = RuntimeError(CAUSE_MARKER)
    return [
        TaskSendSuppressed(message=message),
        TaskSendAsyncContext(task_id=TASK_ID, payload=payload, message=message),
        TaskSendValidationFailed(message=message, cause=cause),
        TaskSendEnqueueFailed(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            retryable=True,
            cause=cause,
        ),
        TaskSendPayloadMismatch(task_id=TASK_ID, payload=payload, message=message),
        TaskSendPayloadTooLarge(message=message, size_bytes=2048, limit_bytes=1024),
        TaskSendIdempotencyKeyConflict(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            owner_task_id=OWNER_TASK_ID,
        ),
        TaskSendReleaseLineNewer(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            stored='release line 3',
            own_line=2,
        ),
        TaskSendReleaseLineSuperseded(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            own_line=2,
            to_line=3,
        ),
        TaskSendReleaseLineNotYetAdvanced(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            stored='release line 2, settled',
            own_line=3,
        ),
        TaskSendReleaseLineMigrationFailed(
            task_id=TASK_ID,
            payload=payload,
            message=message,
            from_line=2,
            to_line=3,
            own_line=3,
            version=1031,
            sqlstate='23505',
            failure='duplicate key value',
            failed_at='2026-12-02 08:30:00 UTC',
        ),
    ]


def _refused_variants() -> list[TaskSendError]:
    accepted = set(get_args(TaskSendResendable.__value__))
    return [error for error in _every_variant() if type(error) not in accepted]


def _make_app() -> MagicMock:
    app = MagicMock()
    app.config.queue_mode.name = 'DEFAULT'
    app.config.resend_on_transient_error = False
    app.config.payload = PayloadPolicy()
    app.are_sends_suppressed.return_value = False
    app.send_telemetry.return_value = NO_SEND_TELEMETRY
    app.validate_queue.return_value = 'default'
    return app


def _wrapper(app: MagicMock) -> Any:
    def good_fn(*, x: int) -> Result[int, TaskError]:
        return Ok(x)

    return create_task_wrapper(good_fn, app, 'test.good_fn')


def _broker_returning(app: MagicMock, error: DatabaseOperationError) -> MagicMock:
    broker = MagicMock()
    broker.enqueue.return_value = Err(error)
    app.get_broker.return_value = broker
    return broker


@pytest.mark.unit
class TestVariantCatalog:
    def test_each_code_has_exactly_one_variant(self) -> None:
        codes = [variant.code for variant in union_members(TaskSendError)]

        assert len(codes) == len(set(codes))
        assert set(codes) == set(TaskSendErrorCode)

    def test_the_fixture_builds_every_variant(self) -> None:
        built = {type(error) for error in _every_variant()}

        assert built == set(union_members(TaskSendError))

    def test_resendable_alias_lists_the_accepted_variants(self) -> None:
        assert set(get_args(TaskSendResendable.__value__)) == {
            TaskSendEnqueueFailed,
            TaskSendAsyncContext,
            TaskSendReleaseLineNotYetAdvanced,
        }

    @pytest.mark.parametrize(
        'error', _every_variant(), ids=lambda error: type(error).__name__,
    )
    def test_repr_hides_payload_message_and_cause(self, error: TaskSendError) -> None:
        for text in (repr(error), str(error)):
            assert text.startswith(f'{type(error).__name__}(')
            assert PAYLOAD_MARKER not in text
            assert MESSAGE_MARKER not in text
            assert CAUSE_MARKER not in text

    def test_no_cause_instances_are_equal(self) -> None:
        assert NoCause() == NoCause()


@pytest.mark.unit
class TestValidationFailedCause:
    def test_positional_args_give_no_cause(self) -> None:
        app = _make_app()

        result = _wrapper(app).send(1)

        assert is_err(result)
        assert isinstance(result.err_value, TaskSendValidationFailed)
        assert result.err_value.cause == NoCause()
        assert 'positional' in result.err_value.message
        app.get_broker.assert_not_called()

    def test_kwargs_that_fail_their_type_give_a_cause_without_input(self) -> None:
        app = _make_app()
        marker = 'send-marker-7f3a'

        result = _wrapper(app).send(x=marker)

        assert is_err(result)
        err = result.err_value
        assert isinstance(err, TaskSendValidationFailed)
        assert isinstance(err.cause, ValueValidationError)
        assert err.cause.__context__ is None
        assert err.cause.__cause__ is None
        assert '[int_type]' in err.message
        assert marker not in err.message
        assert marker not in str(err.cause)
        app.get_broker.assert_not_called()


@pytest.mark.unit
class TestEnqueueFailedCause:
    def test_broker_data_check_without_exception_gives_no_cause(self) -> None:
        app = _make_app()
        _broker_returning(app, DatabaseEnqueueFailed(
            message='task row is gone before the key was bound',
            retryable=False,
            cause=NoCause(),
        ))

        result = _wrapper(app).send(x=1)

        assert is_err(result)
        assert isinstance(result.err_value, TaskSendEnqueueFailed)
        assert result.err_value.cause == NoCause()
        assert result.err_value.retryable is False

    def test_broker_exception_is_kept(self) -> None:
        app = _make_app()
        cause = ConnectionError('db gone')
        _broker_returning(app, DatabaseEnqueueFailed(
            message='db gone',
            retryable=True,
            cause=cause,
        ))

        result = _wrapper(app).send(x=1)

        assert is_err(result)
        assert isinstance(result.err_value, TaskSendEnqueueFailed)
        assert result.err_value.cause is cause
        assert result.err_value.retryable is True

    @pytest.mark.parametrize('form', ['send', 'send_async', 'delayed_send', 'delayed_send_async'])
    def test_broker_init_failure_propagates(self, form: str) -> None:
        """``get_broker()`` raises ``DATABASE_INIT_FAILED`` as a fail-fast error.

        Every send form, with or without a delay, lets it propagate; no form turns it
        into ``TaskSendEnqueueFailed``.
        """
        app = _make_app()
        init_failure = HorsiesError(
            message='Failed to initialize broker: bad url',
            code=HorsiesErrorCode.DATABASE_INIT_FAILED,
        )
        app.get_broker.side_effect = init_failure
        wrapper = _wrapper(app)

        with pytest.raises(HorsiesError) as exc_info:
            match form:
                case 'send':
                    wrapper.send(x=1)
                case 'send_async':
                    asyncio.run(wrapper.send_async(x=1))
                case 'delayed_send':
                    wrapper.with_options(delay_seconds=5).send(x=1)
                case 'delayed_send_async':
                    asyncio.run(wrapper.with_options(delay_seconds=5).send_async(x=1))
                case _:
                    raise AssertionError(f'unknown form: {form}')

        assert exc_info.value is init_failure
        app.get_broker.assert_called_once_with()


@pytest.mark.unit
class TestResendRefusesOtherVariants:
    """A caller without a type checker can pass a refused variant."""

    def test_the_fixture_has_eight_refused_variants(self) -> None:
        assert len(_refused_variants()) == 8

    @pytest.mark.parametrize(
        'error', _refused_variants(), ids=lambda error: type(error).__name__,
    )
    def test_resend_fails_an_assertion_that_names_the_variant(
        self, error: TaskSendError,
    ) -> None:
        app = _make_app()

        with pytest.raises(AssertionError) as raised:
            _wrapper(app).resend(error)

        text = str(raised.value)
        assert f'got: {type(error).__name__}(' in text
        assert PAYLOAD_MARKER not in text
        assert MESSAGE_MARKER not in text
        app.get_broker.assert_not_called()

