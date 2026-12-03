"""The cut of the texts of a stored exception record: the rule of the core,
``flatten_exception``, the library messages, the largest error envelope
against ``MIN_STORED_SIZE``, and the code that an over-bound error envelope
keeps."""

from __future__ import annotations

import json
from typing import Any, Final

import pytest

import horsies._core as core
from horsies._catalog.exception_bounds import (
    EXCEPTION_CUT_MARK,
    MAX_EXCEPTION_TEXT_BYTES,
    MAX_TRACEBACK_BYTES,
    MIN_STORED_SIZE,
)
from horsies.core.codec.error_payload import (
    bounded_exception_text,
    bounded_exception_type_name,
    flatten_exception,
    serialize_error_payload,
)
from horsies.core.codec.exception_cut import KeptEnd, cut_exception_text
from horsies.core.models.tasks import OperationalCode, TaskError
from horsies.core.worker import child_main
from horsies.core.worker import child_runner
from horsies.core.worker.run_return import (
    RefusedError,
    RefusedValue,
    ResultEnvelope,
)

CONTROL: Final = '\x01'
"""A character that JSON writes as ``\\u0001``: six bytes for one."""

LONGEST_TASK_NAME: Final = CONTROL * 255

MARK_BYTES: Final = len(EXCEPTION_CUT_MARK.encode('utf-8'))


def utf8_length(text: str) -> int:
    return len(text.encode('utf-8', 'surrogatepass'))


@pytest.mark.unit
class TestCutExceptionText:
    @pytest.mark.parametrize('kept_end', [KeptEnd.HEAD, KeptEnd.TAIL])
    def test_a_text_at_the_bound_is_kept_whole(self, kept_end: KeptEnd) -> None:
        text = 'é' * (MAX_EXCEPTION_TEXT_BYTES // 2)

        assert cut_exception_text(text, MAX_EXCEPTION_TEXT_BYTES, kept_end) == text

    def test_a_text_one_byte_over_the_bound_keeps_its_head_and_ends_with_the_mark(self) -> None:
        text = 'x' * (MAX_EXCEPTION_TEXT_BYTES + 1)

        cut = cut_exception_text(text, MAX_EXCEPTION_TEXT_BYTES, KeptEnd.HEAD)

        assert utf8_length(cut) == MAX_EXCEPTION_TEXT_BYTES
        assert cut == 'x' * (MAX_EXCEPTION_TEXT_BYTES - MARK_BYTES) + EXCEPTION_CUT_MARK

    def test_a_text_one_byte_over_the_bound_keeps_its_tail_and_starts_with_the_mark(self) -> None:
        text = 'a' + 'x' * MAX_TRACEBACK_BYTES

        cut = cut_exception_text(text, MAX_TRACEBACK_BYTES, KeptEnd.TAIL)

        assert utf8_length(cut) == MAX_TRACEBACK_BYTES
        assert cut == EXCEPTION_CUT_MARK + 'x' * (MAX_TRACEBACK_BYTES - MARK_BYTES)

    def test_a_four_byte_character_across_the_cut_is_not_split(self) -> None:
        text = '\U0001f600' * 4
        bound = 8 + MARK_BYTES + 1

        head = cut_exception_text(text, bound, KeptEnd.HEAD)
        tail = cut_exception_text(text, bound, KeptEnd.TAIL)

        assert head == '\U0001f600' * 2 + EXCEPTION_CUT_MARK
        assert tail == EXCEPTION_CUT_MARK + '\U0001f600' * 2

    def test_a_lone_surrogate_counts_three_bytes(self) -> None:
        text = '\udc80' * 4
        bound = 6 + MARK_BYTES

        assert cut_exception_text(text, bound, KeptEnd.HEAD) == '\udc80' * 2 + EXCEPTION_CUT_MARK


@pytest.mark.unit
class TestFlattenExceptionCuts:
    def test_each_text_field_is_cut_at_its_bound(self) -> None:
        class Long(Exception):
            pass

        Long.__name__ = 'N' * (MAX_EXCEPTION_TEXT_BYTES + 1)
        Long.__module__ = 'm' * (MAX_EXCEPTION_TEXT_BYTES + 1)
        record = flatten_exception(Long('x' * (MAX_EXCEPTION_TEXT_BYTES + 1)))

        for text in (record['type'], record['module'], record['message'], record['repr']):
            assert utf8_length(text) <= MAX_EXCEPTION_TEXT_BYTES
            assert text.endswith(EXCEPTION_CUT_MARK)

    def test_the_traceback_keeps_the_newest_frames_and_the_final_exception(self) -> None:
        def raise_deep(depth: int) -> None:
            if depth == 0:
                raise ValueError('the final exception')
            raise_deep(depth - 1)

        raised: list[ValueError] = []
        try:
            raise_deep(60)
        except ValueError as exc:
            exc.add_note('n' * MAX_TRACEBACK_BYTES)
            raised.append(exc)
        record = flatten_exception(raised[0])

        assert utf8_length(record['traceback']) <= MAX_TRACEBACK_BYTES
        assert record['traceback'].startswith(EXCEPTION_CUT_MARK)
        assert record['traceback'].endswith('n\n')

    def test_a_short_exception_is_stored_whole(self) -> None:
        record = flatten_exception(ValueError('bad amount'))

        assert record['type'] == 'ValueError'
        assert record['message'] == 'bad amount'
        assert record['repr'] == "ValueError('bad amount')"
        assert EXCEPTION_CUT_MARK not in record['traceback']

    def test_a_task_error_with_a_live_exception_is_cut_where_it_is_serialized(self) -> None:
        error: TaskError[Any] = TaskError(
            code=OperationalCode.UNHANDLED_EXCEPTION,
            message='m',
            exception=ValueError('x' * (MAX_EXCEPTION_TEXT_BYTES + 1)),
        )

        dumped = error.model_dump(mode='json')

        assert utf8_length(dumped['exception']['message']) == MAX_EXCEPTION_TEXT_BYTES
        assert dumped['exception']['message'].endswith(EXCEPTION_CUT_MARK)


@pytest.mark.unit
class TestLibraryMessagesAreCut:
    def test_the_message_of_a_task_that_raised_is_cut(self) -> None:
        exc = ValueError('x' * (MAX_EXCEPTION_TEXT_BYTES + 1))

        encoded = child_runner._task_exception_response('app.tasks.t', exc)  # pyright: ignore[reportPrivateUsage]

        text = encoded.envelope.text
        assert isinstance(text, str)
        error = json.loads(text)['err']
        assert utf8_length(error['message']) <= (
            len('ValueError: ') + MAX_EXCEPTION_TEXT_BYTES
        )
        assert error['message'].endswith(EXCEPTION_CUT_MARK)

    def test_the_type_name_and_the_text_helpers_cut_at_the_bound(self) -> None:
        class Long(Exception):
            pass

        Long.__name__ = 'N' * (MAX_EXCEPTION_TEXT_BYTES + 1)
        exc = Long('y' * (MAX_EXCEPTION_TEXT_BYTES + 1))

        assert utf8_length(bounded_exception_type_name(exc)) == MAX_EXCEPTION_TEXT_BYTES
        assert utf8_length(bounded_exception_text(exc)) == MAX_EXCEPTION_TEXT_BYTES


@pytest.mark.unit
def test_the_largest_python_error_envelope_fits_the_least_stored_size() -> None:
    """Each text at its cut, each byte a control character that JSON writes
    as six bytes, and the longest task name."""

    class Worst(Exception):
        pass

    Worst.__name__ = CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1)
    Worst.__module__ = CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1)
    try:
        raise Worst(CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1))
    except Worst as exc:
        exc.add_note(CONTROL * (MAX_TRACEBACK_BYTES + 1))
        error: TaskError[Any] = TaskError(
            code=OperationalCode.UNHANDLED_EXCEPTION,
            message=(
                f'Unhandled exception in task {LONGEST_TASK_NAME}: '
                f'{bounded_exception_type_name(exc)}: {bounded_exception_text(exc)}'
            ),
            data={
                'exception_type': bounded_exception_type_name(exc),
                'task_name': LONGEST_TASK_NAME,
            },
            exception=exc,
        )

    envelope = serialize_error_payload(error)

    assert '"WORKER_SERIALIZATION_ERROR"' not in envelope
    assert utf8_length(envelope) <= MIN_STORED_SIZE


@pytest.mark.unit
class TestAnOverBoundErrorKeepsItsCode:
    def test_a_built_in_code_is_named_in_the_data(self) -> None:
        envelope = ResultEnvelope('x' * 11, RefusedError('UNHANDLED_EXCEPTION'))

        bounded = _bounded_under_ten_bytes(envelope)

        assert isinstance(bounded.text, str)
        data = json.loads(bounded.text)['err']['data']
        assert data['refused_outcome'] == 'error'
        assert data['refused_error_code'] == 'UNHANDLED_EXCEPTION'

    def test_a_custom_code_is_named_in_the_data(self) -> None:
        envelope = ResultEnvelope('x' * 11, RefusedError('PAYMENT_DECLINED'))

        bounded = _bounded_under_ten_bytes(envelope)

        assert bounded.text == core.error_over_bound_envelope_text(
            'app.tasks.t', 'PAYMENT_DECLINED',
        )

    def test_a_value_is_named_without_a_code(self) -> None:
        bounded = _bounded_under_ten_bytes(ResultEnvelope('x' * 11, RefusedValue()))

        assert isinstance(bounded.text, str)
        data = json.loads(bounded.text)['err']['data']
        assert data['refused_outcome'] == 'value'
        assert 'refused_error_code' not in data

    def test_the_stored_code_of_the_over_bound_error_is_the_serialization_error(self) -> None:
        bounded = _bounded_under_ten_bytes(
            ResultEnvelope('x' * 11, RefusedError('UNHANDLED_EXCEPTION')),
        )

        assert isinstance(bounded.text, str)
        stored = json.loads(bounded.text)['err']['error_code']
        assert stored == {'__builtin_task_code__': 'WORKER_SERIALIZATION_ERROR'}
        assert bounded.refused == RefusedError('WORKER_SERIALIZATION_ERROR')


@pytest.mark.unit
class TestTheBuildersOfAnEnvelopeNameWhatItHolds:
    def test_an_error_built_by_the_run_names_its_code(self) -> None:
        encoded = child_runner._encoded_error(  # pyright: ignore[reportPrivateUsage]
            TaskError(code=OperationalCode.TASK_EXCEPTION, message='boom'),
        )

        assert encoded.envelope.refused == RefusedError('TASK_EXCEPTION')

    def test_a_custom_code_is_named_by_its_text(self) -> None:
        encoded = child_runner._encoded_error(  # pyright: ignore[reportPrivateUsage]
            TaskError(code='PAYMENT_DECLINED', message='no'),
        )

        assert encoded.envelope.refused == RefusedError('PAYMENT_DECLINED')

    def test_the_over_bound_error_names_the_serialization_error(self) -> None:
        encoded = child_runner._result_over_bound_response('app.tasks.t')  # pyright: ignore[reportPrivateUsage]

        assert encoded.envelope.refused == RefusedError('WORKER_SERIALIZATION_ERROR')


def _bounded_under_ten_bytes(envelope: ResultEnvelope) -> ResultEnvelope:
    """``bounded_envelope`` with the body bound lowered to ten bytes."""
    patch = pytest.MonkeyPatch()
    try:
        patch.setattr(child_main, 'MAX_BODY_BYTES', 10)
        return child_main.bounded_envelope('app.tasks.t', envelope)
    finally:
        patch.undo()
