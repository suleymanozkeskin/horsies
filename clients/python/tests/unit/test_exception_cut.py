"""The cut of the texts of a stored exception record: the rule of the core,
``flatten_exception``, the library messages, the largest error envelope
against ``MIN_STORED_SIZE``, and the bound of every result envelope at the
builder that knows its outcome, with the code that an over-bound error keeps."""

from __future__ import annotations

import json
from types import SimpleNamespace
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
    bounded_function_name,
    flatten_exception,
    serialize_error_payload,
)
from horsies.core.codec.exception_cut import (
    ExceptionTextBound,
    KeptEnd,
    bound_bytes,
    cut_exception_text,
)
from horsies.core.codec.json_io import SerializationError
from horsies.core.models.tasks import OperationalCode, TaskError
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker import child_runner
from horsies.core.worker.child_frames import MAX_BODY_BYTES
from horsies.core.worker.run_return import (
    EncodedResult,
    NothingRaised,
    ResultEnvelope,
    ResultFailed,
    ResultSucceeded,
)

CONTROL: Final = '\x01'
"""A character that JSON writes as ``\\u0001``: six bytes for one."""

LONGEST_TASK_NAME: Final = CONTROL * 255

MARK_BYTES: Final = len(EXCEPTION_CUT_MARK.encode('utf-8'))

LOWERED_BODY_BYTES: Final = 10
"""The frame body bound of a test that puts an envelope above it."""

TASK_NAME: Final = 'app.tasks.t'


def utf8_length(text: str) -> int:
    return len(text.encode('utf-8', 'surrogatepass'))


@pytest.mark.unit
class TestBoundBytes:
    def test_the_text_bound_is_the_exception_text_size(self) -> None:
        assert bound_bytes(ExceptionTextBound.TEXT) == MAX_EXCEPTION_TEXT_BYTES

    def test_the_traceback_bound_is_the_traceback_size(self) -> None:
        assert bound_bytes(ExceptionTextBound.TRACEBACK) == MAX_TRACEBACK_BYTES


@pytest.mark.unit
class TestCutExceptionText:
    @pytest.mark.parametrize('kept_end', [KeptEnd.HEAD, KeptEnd.TAIL])
    def test_a_text_at_the_bound_is_kept_whole(self, kept_end: KeptEnd) -> None:
        text = 'é' * (MAX_EXCEPTION_TEXT_BYTES // 2)

        assert cut_exception_text(text, ExceptionTextBound.TEXT, kept_end) == text

    def test_a_text_one_byte_over_the_bound_keeps_its_head_and_ends_with_the_mark(self) -> None:
        text = 'x' * (MAX_EXCEPTION_TEXT_BYTES + 1)

        cut = cut_exception_text(text, ExceptionTextBound.TEXT, KeptEnd.HEAD)

        assert utf8_length(cut) == MAX_EXCEPTION_TEXT_BYTES
        assert cut == 'x' * (MAX_EXCEPTION_TEXT_BYTES - MARK_BYTES) + EXCEPTION_CUT_MARK

    def test_a_text_one_byte_over_the_bound_keeps_its_tail_and_starts_with_the_mark(self) -> None:
        text = 'a' + 'x' * MAX_TRACEBACK_BYTES

        cut = cut_exception_text(text, ExceptionTextBound.TRACEBACK, KeptEnd.TAIL)

        assert utf8_length(cut) == MAX_TRACEBACK_BYTES
        assert cut == EXCEPTION_CUT_MARK + 'x' * (MAX_TRACEBACK_BYTES - MARK_BYTES)

    def test_a_four_byte_character_across_the_cut_is_not_split(self) -> None:
        """The text is one byte over the bound, and the kept bytes end (head)
        or start (tail) inside the second byte of a four-byte character."""
        plain = 'x' * (MAX_EXCEPTION_TEXT_BYTES - MARK_BYTES - 2)

        head = cut_exception_text(plain + '\U0001f600' * 2, ExceptionTextBound.TEXT, KeptEnd.HEAD)
        tail = cut_exception_text('\U0001f600' * 2 + plain, ExceptionTextBound.TEXT, KeptEnd.TAIL)

        assert head == plain + EXCEPTION_CUT_MARK
        assert tail == EXCEPTION_CUT_MARK + plain

    def test_a_lone_surrogate_counts_three_bytes(self) -> None:
        text = '\udc80' * (MAX_EXCEPTION_TEXT_BYTES // 3 + 1)
        kept = (MAX_EXCEPTION_TEXT_BYTES - MARK_BYTES) // 3

        cut = cut_exception_text(text, ExceptionTextBound.TEXT, KeptEnd.HEAD)

        assert cut == '\udc80' * kept + EXCEPTION_CUT_MARK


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
    as six bytes, and the longest task name. The message is the one of a
    task wrapper (``create_task_wrapper``), with a function name above its
    cut."""

    class Worst(Exception):
        pass

    def worst_function() -> None:
        pass

    worst_function.__name__ = CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1)

    Worst.__name__ = CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1)
    Worst.__module__ = CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1)
    try:
        raise Worst(CONTROL * (MAX_EXCEPTION_TEXT_BYTES + 1))
    except Worst as exc:
        exc.add_note(CONTROL * (MAX_TRACEBACK_BYTES + 1))
        error: TaskError[Any] = TaskError(
            code=OperationalCode.UNHANDLED_EXCEPTION,
            message=(
                f'Unhandled exception in task {bounded_function_name(worst_function)}: '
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
class TestEncodedResult:
    def test_a_text_within_the_bound_keeps_its_outcome(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)
        outcome = ResultFailed('PAYMENT_DECLINED', NothingRaised())

        encoded = child_runner.encoded_result(TASK_NAME, 'x' * LOWERED_BODY_BYTES, outcome)

        assert encoded == EncodedResult(ResultEnvelope('x' * LOWERED_BODY_BYTES), outcome)

    def test_an_ascii_text_is_counted_by_its_length(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)

        over = child_runner.encoded_result(
            TASK_NAME, 'x' * (LOWERED_BODY_BYTES + 1), ResultSucceeded(),
        )

        assert over.envelope.text == core.result_over_bound_envelope_text(TASK_NAME)

    def test_a_text_with_other_than_ascii_is_counted_in_bytes(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Five characters of two bytes are 10 bytes, at the bound; six are
        12 bytes, above it, though 6 characters are under it."""
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)
        at_the_bound = child_runner.encoded_result(TASK_NAME, '\u00e9' * 5, ResultSucceeded())

        over = child_runner.encoded_result(TASK_NAME, '\u00e9' * 6, ResultSucceeded())

        assert at_the_bound.envelope.text == '\u00e9' * 5
        assert over.envelope.text == core.result_over_bound_envelope_text(TASK_NAME)

    def test_a_value_above_the_bound_stores_the_text_and_outcome_of_the_core(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The lowered bound keeps every compared text small, so a failure
        reports in a short diff."""
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)
        text = json.dumps(
            {'__h_task_result__': True, 'ok': 'x' * LOWERED_BODY_BYTES, 'err': None},
        )

        encoded = child_runner.encoded_result(TASK_NAME, text, ResultSucceeded())

        assert encoded == EncodedResult(
            ResultEnvelope(core.result_over_bound_envelope_text(TASK_NAME)),
            child_runner.OVER_BOUND_OUTCOME,
        )

    def test_the_bound_of_the_builder_is_the_frame_body_bound_of_the_core(self) -> None:
        """The tests above lower ``child_runner.MAX_BODY_BYTES``; this one pins
        the value that the builder reads to the frame body bound
        (``child_frames.MAX_BODY_BYTES``, the core's), without a text of that
        size."""
        assert child_runner.MAX_BODY_BYTES == MAX_BODY_BYTES


@pytest.mark.unit
class TestOverBoundResult:
    def test_a_built_in_code_is_named_in_the_data(self) -> None:
        encoded = child_runner.over_bound_result(
            TASK_NAME, ResultFailed('UNHANDLED_EXCEPTION', NothingRaised()),
        )

        data = _stored_error(encoded)['data']
        assert data['refused_outcome'] == 'error'
        assert data['refused_error_code'] == 'UNHANDLED_EXCEPTION'

    def test_a_custom_code_is_named_in_the_data(self) -> None:
        encoded = child_runner.over_bound_result(
            TASK_NAME, ResultFailed('PAYMENT_DECLINED', NothingRaised()),
        )

        assert encoded.envelope.text == core.error_over_bound_envelope_text(
            TASK_NAME, 'PAYMENT_DECLINED',
        )

    def test_a_value_is_named_without_a_code(self) -> None:
        encoded = child_runner.over_bound_result(TASK_NAME, ResultSucceeded())

        data = _stored_error(encoded)['data']
        assert data['refused_outcome'] == 'value'
        assert 'refused_error_code' not in data

    def test_the_outcome_is_the_stored_serialization_error(self) -> None:
        refused = ResultFailed('UNHANDLED_EXCEPTION', NothingRaised())

        encoded = child_runner.over_bound_result(TASK_NAME, refused)

        stored = _stored_error(encoded)['error_code']
        assert stored == {'__builtin_task_code__': 'WORKER_SERIALIZATION_ERROR'}
        assert encoded.outcome == ResultFailed('WORKER_SERIALIZATION_ERROR', NothingRaised())


@pytest.mark.unit
class TestEveryBuilderBoundsItsEnvelope:
    def test_an_error_that_the_run_built_keeps_its_code(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)

        encoded = child_runner._serialization_error_response(  # pyright: ignore[reportPrivateUsage]
            TASK_NAME, SerializationError('the value is not JSON'),
        )

        assert encoded == child_runner.over_bound_result(
            TASK_NAME, ResultFailed('WORKER_SERIALIZATION_ERROR', NothingRaised()),
        )

    def test_a_task_s_own_error_keeps_its_code(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The encode of an error dumps its envelope (``dumps_json``) and
        bounds the text."""
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)
        out: Result[int, TaskError[Any]] = Err(
            TaskError(code='PAYMENT_DECLINED', message='the card was declined'),
        )

        encoded = child_runner.encoded_body_end(
            TASK_NAME, SimpleNamespace(task_ok_type=int), out,
        )

        assert encoded == EncodedResult(
            ResultEnvelope(core.error_over_bound_envelope_text(TASK_NAME, 'PAYMENT_DECLINED')),
            child_runner.OVER_BOUND_OUTCOME,
        )

    def test_a_value_of_the_one_pass_encoder_is_named_as_a_value(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_runner, 'MAX_BODY_BYTES', LOWERED_BODY_BYTES)
        out: Result[str, TaskError[Any]] = Ok('x' * LOWERED_BODY_BYTES)

        encoded = child_runner.encoded_body_end(
            TASK_NAME, SimpleNamespace(task_ok_type=str), out,
        )

        assert encoded == EncodedResult(
            ResultEnvelope(core.result_over_bound_envelope_text(TASK_NAME)),
            child_runner.OVER_BOUND_OUTCOME,
        )


def _stored_error(encoded: EncodedResult) -> dict[str, Any]:
    """The ``err`` of the stored envelope text of ``encoded``."""
    text = encoded.envelope.text
    assert isinstance(text, str)
    error: dict[str, Any] = json.loads(text)['err']
    return error
