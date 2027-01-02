"""Every vector of the core's golden fixtures that the Python client decodes, decoded and compared.

The fixtures are in `core/tests/fixtures/` (`stored_forms/`, `stored_forms_v57/`, `event_wire/`,
`schedule_pattern/`). The core's own tests write or check each vector; this file reads the same files and decodes
each with the client's decoders:

- a stored value text: `parse_json_bytes` and `decode_parsed` (what `decode_bytes` runs);
- a stored error (code, message, data): `decode_error_outcome`;
- the codec header of stored data: `_unwrap_stored_bytes`;
- a feed event wire value: `decode_feed_event_raw`;
- the stored code names: the client enums.

The other direction has the same vectors: `encode_value` writes the value of a stored value text with that text.

A vector that the client decodes to another value is a client bug. Each one is listed in `KNOWN_DRIFT` with its
reason and runs as a strict xfail, so the fix of the client turns the row red until the entry is removed.

The forms that no client decodes have no test here: `task_options.json` and `trace_carrier.json` (the core reads
and writes them), `feed_packed_v57.json` (the database function `perennial_feed_event` writes them; the core reads
them), and the bytes of an `HSTE` envelope (the core splits them into code, message and data before a client sees
them).
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import math
from decimal import Decimal
from enum import Enum, IntEnum
from pathlib import Path
from typing import Any, Final, Literal, cast
from uuid import UUID

import pytest

from perennial import PerennialDefect
from perennial._catalog import events as ev
from perennial._catalog.catalog import QuarantineReason, WorkflowRunStateCode
from perennial._outcomes import NotCompleted
from perennial._reasons import BuiltInFailure, WorkflowFailureCause
from perennial._runs import EncodedError
from perennial._outcomes import Err, Ok
from perennial.core.codec import (
    decode_bytes,
    decode_error_outcome,
    decode_parsed,
    encode_value,
    parse_json_bytes,
)
from perennial.core.codec_failures import BytesNotJson
# SAFETY: the test pins the private stored-bytes helpers; no public name exposes them
from perennial.core.durable import _unwrap_stored_bytes, _workflow_state_enum  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from perennial.core.events_conv import decode_feed_event_raw

FIXTURES: Final[Path] = Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures'
ENDED_AT: Final[dt.datetime] = dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc)

type Row = dict[str, object]  # SAFETY: a row of a golden fixture is a JSON object: text keys, values of any JSON type that the helpers below check one by one


def _unwrap[T](result: Ok[T] | Err[object]) -> T:
    """The value of an `Ok`; an `Err` fails the test with its text."""
    match result:
        case Ok(value):
            return value
        case Err(failure):
            raise AssertionError(f'the client refused the vector: {failure!r}')


# --------------------------------------------------------------------------------------------------------------
# Known drift: vector name -> why the client does not decode it to the expected value.
# Keys are `<file>::<vector name>`.
# --------------------------------------------------------------------------------------------------------------
KNOWN_DRIFT: Final[dict[str, str]] = {
    'task_input::bytes_utf8': 'the client reads bytes as base64 text; the core vector stores them as UTF-8 text',
    'result_envelope::ok_bytes': 'the client reads bytes as base64 text; the core vector stores them as UTF-8 text',
    'task_input::datetime_naive': 'the client refuses a datetime without an offset ("must be timezone-aware")',
    'task_input::datetime_naive_whole_milliseconds': 'the client refuses a datetime without an offset ("must be timezone-aware")',
}



def _as_text(value: object) -> str:  # SAFETY: `value` is a member of a parsed JSON fixture, of any JSON type; the assert refuses all but text
    assert isinstance(value, str), f'{value!r} is not a string'
    return value


def _as_text_or_none(value: object) -> str | None:  # SAFETY: `value` is a member of a parsed JSON fixture, of any JSON type; the assert refuses all but text and null
    assert value is None or isinstance(value, str), f'{value!r} is neither a string nor null'
    return value


def _as_list(value: object) -> list[object]:  # SAFETY: `value` is a member of a parsed JSON fixture, of any JSON type; the assert refuses all but a list
    assert isinstance(value, list), f'{value!r} is not a list'
    # SAFETY: the assert above proves a list; the members of a JSON array are of any JSON type
    return cast('list[object]', value)


def _as_row(value: object) -> Row:  # SAFETY: `value` is a member of a parsed JSON fixture, of any JSON type; the assert refuses all but an object
    assert isinstance(value, dict), f'{value!r} is not an object'
    # SAFETY: the assert above proves a dict; the keys of a JSON object are text
    return cast('Row', value)


def _load(relative: str) -> Row:
    return _as_row(json.loads((FIXTURES / relative).read_text(encoding='utf-8')))


def _rows(document: Row, key: str) -> list[Row]:
    return [_as_row(row) for row in _as_list(document[key])]


def _text(row: Row, key: str) -> str:
    value = row[key]
    assert isinstance(value, str), f'{key} is not a string'
    return value


def _cases(file_key: str, rows: list[Row]) -> list[pytest.ParameterSet]:
    """The pytest params of `rows`: the vector name as id, a strict xfail for a known drift."""
    params: list[pytest.ParameterSet] = []
    for row in rows:
        name = _text(row, 'name')
        reason = KNOWN_DRIFT.get(f'{file_key}::{name}')
        marks = [pytest.mark.xfail(strict=True, reason=reason, raises=(AssertionError, ValueError))] if reason else []
        params.append(pytest.param(row, id=name, marks=marks))
    return params


# --------------------------------------------------------------------------------------------------------------
# The neutral notation of the vector files, as Python values and annotations (README of `stored_forms/`).
# --------------------------------------------------------------------------------------------------------------
class Color(str, Enum):
    RED = 'red'
    GREEN = 'green'


class Level(IntEnum):
    LOW = 1
    HIGH = 3


@dataclasses.dataclass(frozen=True)
class Order:
    id: int
    amount: float


@dataclasses.dataclass(frozen=True)
class Noted:
    id: int
    note: str | None


@dataclasses.dataclass(frozen=True)
class Card:
    kind: Literal['card']
    last4: str


@dataclasses.dataclass(frozen=True)
class Transfer:
    kind: Literal['transfer']
    iban: str


@dataclasses.dataclass(frozen=True)
class Section:
    title: str
    children: list['Section']


def _payment(notation: object) -> Card | Transfer:  # SAFETY: `notation` is the value of a vector in the neutral notation of the fixtures; each member is checked as text
    fields = {key: _as_text(item) for key, item in _as_row(notation).items()}
    match fields:
        case {'kind': 'card', 'last4': last4}:
            return Card(kind='card', last4=last4)
        case {'kind': 'transfer', 'iban': iban}:
            return Transfer(kind='transfer', iban=iban)
        case _:
            raise AssertionError(f'unknown payment {fields!r}')


def _section(notation: object) -> Section:  # SAFETY: `notation` is the value of a vector in the neutral notation of the fixtures; each member is checked before its use
    fields = _as_row(notation)
    return Section(title=_as_text(fields['title']), children=[_section(one) for one in _as_list(fields['children'])])


def _annotation(type_name: str) -> object:
    match type_name:
        case 'none':
            return type(None)
        case 'bool':
            return bool
        case 'i64' | 'u64' | 'i128' | 'u128' | 'big_int':
            return int
        case 'f64':
            return float
        case 'str':
            return str
        case 'datetime_utc' | 'datetime_offset' | 'datetime_naive':
            return dt.datetime
        case 'date':
            return dt.date
        case 'time':
            return dt.time
        case 'uuid':
            return UUID
        case 'decimal':
            return Decimal
        case 'bytes':
            return bytes
        case 'str_enum':
            return Color
        case 'int_enum':
            return Level
        case 'optional_i64':
            return int | None
        case 'list_i64':
            return list[int]
        case 'map_str_i64':
            return dict[str, int]
        case 'json':
            return object
        case 'record_order':
            return Order
        case 'record_optional':
            return Noted
        case 'record_union':
            return Card | Transfer
        case 'recursive_section':
            return Section
        case _:
            raise AssertionError(f'unknown vector type {type_name!r}')


def _expected(type_name: str, notation: object) -> object:  # SAFETY: `notation` is the value of a vector in the neutral notation of the fixtures (text, list or object); each branch checks its kind
    match type_name:
        case 'none' | 'bool' | 'str' | 'json':
            return notation
        case 'i64' | 'u64' | 'i128' | 'u128' | 'big_int':
            return int(_as_text(notation))
        case 'f64':
            return float(_as_text(notation))
        case 'datetime_utc' | 'datetime_offset' | 'datetime_naive':
            return dt.datetime.fromisoformat(_as_text(notation))
        case 'date':
            return dt.date.fromisoformat(_as_text(notation))
        case 'time':
            return dt.time.fromisoformat(_as_text(notation))
        case 'uuid':
            return UUID(_as_text(notation))
        case 'decimal':
            return Decimal(_as_text(notation))
        case 'bytes':
            return _as_text(notation).encode('utf-8')
        case 'str_enum':
            return Color(_as_text(notation))
        case 'int_enum':
            return Level(int(_as_text(notation)))
        case 'optional_i64':
            return None if notation is None else int(_as_text(notation))
        case 'list_i64':
            return [int(_as_text(item)) for item in _as_list(notation)]
        case 'map_str_i64':
            return {key: int(_as_text(item)) for key, item in _as_row(notation).items()}
        case 'record_order':
            fields = {key: _as_text(item) for key, item in _as_row(notation).items()}
            return Order(id=int(fields['id']), amount=float(fields['amount']))
        case 'record_optional':
            noted = _as_row(notation)
            return Noted(id=int(_as_text(noted['id'])), note=_as_text_or_none(noted['note']))
        case 'record_union':
            return _payment(notation)
        case 'recursive_section':
            return _section(notation)
        case _:
            raise AssertionError(f'unknown vector type {type_name!r}')


def _assert_same_value(got: object, expected: object, what: str) -> None:  # SAFETY: `got` is the value that the client decoded and `expected` is the value of the vector, of any type; the function compares their types and values
    assert type(got) is type(expected), f'{what}: decoded {type(got).__name__}, expected {type(expected).__name__}'
    if isinstance(expected, float):
        assert repr(got) == repr(expected), f'{what}: decoded {got!r}, expected {expected!r}'
    else:
        assert got == expected, f'{what}: decoded {got!r}, expected {expected!r}'


def _decode_typed(typed: Row, raw: object, what: str) -> None:  # SAFETY: `raw` is a member of the parsed input, of any JSON type; the decode refuses a value that does not fit its type
    type_name = _text(typed, 'type')
    got = _unwrap(decode_parsed(raw, _annotation(type_name)))
    _assert_same_value(got, _expected(type_name, typed['value']), what)


# --------------------------------------------------------------------------------------------------------------
# stored_forms/task_input.json: one object, one member per parameter.
# --------------------------------------------------------------------------------------------------------------
_TASK_INPUT = _load('stored_forms/task_input.json')


@pytest.mark.parametrize('vector', _cases('task_input', _rows(_TASK_INPUT, 'vectors')))
def test_task_input_each_member_decodes_to_its_value(vector: Row) -> None:
    parsed = _unwrap(parse_json_bytes(_text(vector, 'text').encode('utf-8')))
    members = _as_row(parsed)
    parameters = _rows(vector, 'parameters')
    assert list(members) == [_text(parameter, 'name') for parameter in parameters]
    for parameter in parameters:
        name = _text(parameter, 'name')
        _decode_typed(parameter, members[name], f'{_text(vector, "name")}.{name}')


WRITTEN_IN_ANOTHER_FORM: Final[dict[str, str]] = {
    'datetime_utc_microseconds': '{"value":"2026-08-12T09:10:12.654321+00:00"}',
    'datetime_utc_whole_milliseconds': '{"value":"2026-08-12T09:10:12.500000+00:00"}',
    'datetime_utc_whole_seconds': '{"value":"2026-08-12T09:10:12+00:00"}',
    'datetime_offset_east': '{"value":"2026-08-12T07:10:12.654321+00:00"}',
    'datetime_offset_west': '{"value":"2026-08-12T14:40:12.654321+00:00"}',
    'datetime_offset_zero': '{"value":"2026-08-12T09:10:12.654321+00:00"}',
    'datetime_offset_whole_milliseconds': '{"value":"2026-08-12T07:10:12.500000+00:00"}',
}
"""The vectors whose value the client writes with another text, and that text: an instant is written in UTC with its
offset as digits. Every client reads both texts as one value."""


@pytest.mark.parametrize('vector', _cases('task_input', _rows(_TASK_INPUT, 'vectors')))
def test_task_input_each_value_is_written_with_the_text_of_its_vector(vector: Row) -> None:
    parameters = _rows(vector, 'parameters')
    value = {_text(one, 'name'): _expected(_text(one, 'type'), one['value']) for one in parameters}
    written = _unwrap(encode_value(value)).decode('utf-8')
    assert written == WRITTEN_IN_ANOTHER_FORM.get(_text(vector, 'name'), _text(vector, 'text'))


@pytest.mark.parametrize('refused', _rows(_TASK_INPUT, 'typed_refused_texts'), ids=lambda row: _text(row, 'name'))
def test_task_input_text_that_does_not_fit_its_type_is_refused(refused: Row) -> None:
    if _text(refused, 'name') == 'unknown_member':
        pytest.skip('the input is one value; a member that no parameter names is not a decode of a type')
    parsed = _unwrap(parse_json_bytes(_text(refused, 'text').encode('utf-8')))
    members = _as_row(parsed)
    parameters = _rows(refused, 'parameters')
    assert any(
        _refuses(_text(parameter, 'type'), members[_text(parameter, 'name')]) for parameter in parameters
    )


@pytest.mark.parametrize('refused', _rows(_TASK_INPUT, 'refused_texts'), ids=lambda row: _text(row, 'name'))
def test_task_input_strict_refused_text_is_refused_with_first_fault(refused: Row) -> None:
    raw = _text(refused, 'text').encode('utf-8')
    parsed = parse_json_bytes(raw)
    assert isinstance(parsed, Err) and isinstance(parsed.error, BytesNotJson), (
        f'{_text(refused, "name")}: parse_json_bytes accepted refused text'
    )
    decoded = decode_bytes(raw, object)
    assert isinstance(decoded, Err) and isinstance(decoded.error, BytesNotJson), (
        f'{_text(refused, "name")}: decode_bytes accepted refused text'
    )
    expected_text = _as_text_or_none(refused.get('refusal_text'))
    if expected_text is not None:
        assert parsed.error.detail == expected_text, f'{_text(refused, "name")}: {parsed.error.detail!r}'
        assert decoded.error.detail == expected_text, f'{_text(refused, "name")}: {decoded.error.detail!r}'
    if _text(refused, 'core_refusal') == 'DuplicateKey':
        assert 'repeats the key at byte' in parsed.error.detail, parsed.error.detail
        assert 'repeats the key at byte' in decoded.error.detail, decoded.error.detail
    if _text(refused, 'core_refusal') == 'TooDeep':
        assert '300' in parsed.error.detail, parsed.error.detail
        assert '300' in decoded.error.detail, decoded.error.detail


def _refuses(type_name: str, raw: object) -> bool:  # SAFETY: `raw` is a member of the parsed input, of any JSON type; the decode refuses a value that does not fit its type
    return isinstance(decode_parsed(raw, _annotation(type_name)), Err)


# --------------------------------------------------------------------------------------------------------------
# stored_forms/result_envelope.json and error_data.json: the client reads the ok value, or code, message, data.
# --------------------------------------------------------------------------------------------------------------
def _error_data_bytes(data: object) -> bytes | None:  # SAFETY: `data` is the data of an error vector, of any JSON type or null
    if data is None:
        return None
    return json.dumps(data, separators=(',', ':'), ensure_ascii=False).encode('utf-8')


def _check_decoded_error(error: Row, stored_data: object) -> None:  # SAFETY: `stored_data` is the stored data of an error vector, of any JSON type or null
    """Decode (code, message, data) of a vector's error and check what the client gives back."""
    notation = _as_row(error['error_code'])
    message = _as_text_or_none(error['message'])
    data = stored_data if stored_data is not None else error['data']
    code = _as_text(notation['built_in'] if 'built_in' in notation else notation['user'])
    declared = 'user' in notation
    outcome = _unwrap(decode_error_outcome(
        code, message, _error_data_bytes(data), {}, ended_at=ENDED_AT, return_encoded=declared
    ))
    if declared:
        assert isinstance(outcome, EncodedError), f'{code}: decoded {outcome!r}'
        assert outcome.code == code
        if data is None:
            assert outcome.data is None
            return
        assert outcome.data is not None
        # SAFETY: the decoded declared error carries error data with its stored text
        error_data = cast('Any', outcome.data)
        assert json.loads(error_data.text) == data
        return
    assert isinstance(outcome, NotCompleted), f'{code}: decoded {outcome!r}'
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class has a `code` and, for a system failure, a `detail`; the assertions below read them
    assert reason.code.value == code, f'the client reads the code {code} as {reason.code!r}'
    if isinstance(reason, BuiltInFailure):
        assert reason.detail == message


_RESULT_ENVELOPE = _load('stored_forms/result_envelope.json')


@pytest.mark.parametrize('vector', _cases('result_envelope', _rows(_RESULT_ENVELOPE, 'vectors')))
def test_result_envelope_ok_value_or_error_decodes(vector: Row) -> None:
    parsed = _unwrap(parse_json_bytes(_text(vector, 'text').encode('utf-8')))
    envelope = _as_row(parsed)
    match vector:
        case {'ok': ok}:
            _decode_typed(_as_row(ok), envelope['ok'], _text(vector, 'name'))
        case {'err': error}:
            stored = vector.get('stored_data')
            _check_decoded_error(_as_row(error), stored)
        case _:
            raise AssertionError(f'{_text(vector, "name")}: a vector holds ok or err')


@pytest.mark.parametrize('output', _rows(_RESULT_ENVELOPE, 'returned_outputs'), ids=lambda row: _text(row, 'name'))
def test_result_envelope_returned_outputs_match_core_verdict(output: Row) -> None:
    """Every returned-output vector gets the same stored/refused verdict from the Python native walk as from the core."""
    name = _text(output, 'name')
    raw = _text(output, 'text').encode('utf-8')
    expected = _text(output, 'judged')
    decoded = decode_bytes(raw, object)
    if isinstance(decoded, Err):
        assert expected == 'refused', f'{name}: decode_bytes refused {decoded.error!r}'
        return
    encoded = encode_value(decoded.value)
    got = 'stored' if isinstance(encoded, Ok) else 'refused'
    assert got == expected, f'{name}: got {got}, expected {expected} ({encoded!r})'


_ERROR_DATA = _load('stored_forms/error_data.json')


@pytest.mark.parametrize('vector', _cases('error_data', _rows(_ERROR_DATA, 'vectors')))
def test_error_data_decodes_with_its_code(vector: Row) -> None:
    error = _as_row(vector['error'])
    _check_decoded_error(error, None)


# --------------------------------------------------------------------------------------------------------------
# stored_forms_v57/result_envelope_v57.json: code, message, data (codec framed) of a step or workflow end.
# --------------------------------------------------------------------------------------------------------------
_ENVELOPE_V57 = _load('stored_forms_v57/result_envelope_v57.json')


_DECLARED_CODES_OF_V57: Final[frozenset[str]] = frozenset({'PAYMENT_DECLINED', 'STEP_FAILED'})
"""The codes of `result_envelope_v57.json` that a workflow declares: the core's own test names them
(`core/src/stored_form_vectors/workflow_ends.rs`, `is_custom`)."""


class _BodyCodec:
    """A value codec that gives the framed body back, to read the 0x01 frame."""

    def encode(self, plain: bytes, ctx: object) -> bytes:  # SAFETY: the codec protocol passes the codec context, which this codec does not read
        return plain

    def decode(self, stored: bytes, ctx: object) -> bytes:  # SAFETY: the codec protocol passes the codec context, which this codec does not read
        return stored


@pytest.mark.parametrize('vector', _cases('result_envelope_v57', _rows(_ENVELOPE_V57, 'vectors')))
def test_step_end_envelope_code_message_and_data_decode(vector: Row) -> None:
    from perennial import CodecRole
    from perennial._reasons import CallName

    code = _text(vector, 'code')
    message = _as_text_or_none(vector['message'])
    stored_hex = _as_text_or_none(vector['data_stored_hex'])
    data: bytes | None = None
    if stored_hex is not None:
        raw = bytes.fromhex(stored_hex)
        unwrapped = _unwrap_stored_bytes(
            raw,
            role=CodecRole.ERROR_DATA,
            root=cast('Any', None),  # SAFETY: `None` stands in for the root ref: the frame test does not read it
            value_codec=cast('Any', _BodyCodec()),  # SAFETY: `_BodyCodec` stands in for the value codec of the app: it gives the framed body back
            call=CallName.WAIT,
        )
        assert isinstance(unwrapped, bytes)
        assert unwrapped == raw[1:]
        data = unwrapped
    if code in _DECLARED_CODES_OF_V57:
        outcome = _unwrap(decode_error_outcome(code, message, data, {}, ended_at=ENDED_AT, return_encoded=True))
        assert isinstance(outcome, EncodedError)
        assert outcome.code == code
        return
    decoded = decode_error_outcome(code, message, data, {}, ended_at=ENDED_AT)
    if code == WorkflowFailureCause.END_JOIN_NOT_MET.value:
        # An unmet end join reads the members from its stored detail (`EndJoinNotMetDetail` of the core). Data of another
        # form, as in this vector, does not fit.
        assert isinstance(decoded, Err), decoded
        return
    outcome = _unwrap(decoded)
    assert isinstance(outcome, NotCompleted), f'{code}: decoded {outcome!r}'
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class has a `code` and, for a system failure, a `detail`; the assertions below read them
    assert reason.code.value == code, f'the client reads the code {code} as {reason.code!r}'
    if isinstance(reason, BuiltInFailure):
        assert reason.detail == message


def test_stored_value_with_a_codec_frame_and_no_codec_is_a_defect() -> None:
    from perennial import CodecRole
    from perennial._reasons import CallName

    framed = bytes.fromhex('017f7e7d')
    with pytest.raises(PerennialDefect):
        _unwrap_stored_bytes(
            framed, role=CodecRole.ERROR_DATA, root=cast('Any', None), value_codec=None, call=CallName.WAIT  # SAFETY: `None` stands in for the root ref: the frame test does not read it
        )


# --------------------------------------------------------------------------------------------------------------
# stored_forms_v57/workflow_shape_v57.json: the names of the stored codes.
# --------------------------------------------------------------------------------------------------------------
_SHAPE = _load('stored_forms_v57/workflow_shape_v57.json')
_END_STATES: Final[frozenset[str]] = frozenset({'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'})
"""The four stored run states of an ended run: a client reads each as `WorkflowRunStateCode.ENDED`."""

_STEP_KIND_NAMES: Final[frozenset[str]] = frozenset(cast('tuple[str, ...]', ev.StepKindNotice.__value__.__args__))  # type: ignore[attr-defined]  # SAFETY: the alias `StepKindNotice` is a union of `Literal` texts; `__value__.__args__` lists them


@pytest.mark.parametrize(
    'row',
    [
        pytest.param(
            row,
            id=_text(row, 'label'),
            marks=[pytest.mark.xfail(strict=True, reason=f'the client names this step kind differently: {_text(row, "label")}')]
            if _text(row, 'label') in {'wait_first', 'wait_all', 'join_node'}
            else [],
        )
        for row in _rows(_SHAPE, 'step_kinds')
    ],
)
def test_each_stored_step_kind_is_a_step_kind_of_the_client(row: Row) -> None:
    assert _text(row, 'label').upper() in _STEP_KIND_NAMES


@pytest.mark.parametrize('row', _rows(_SHAPE, 'quarantine_reasons'), ids=lambda row: _text(row, 'name'))
def test_each_stored_quarantine_reason_is_a_reason_of_the_client(row: Row) -> None:
    assert QuarantineReason(_text(row, 'name')).value == _text(row, 'name')


@pytest.mark.parametrize(
    'row',
    [
        pytest.param(
            row,
            id=_text(row, 'name'),
        )
        for row in _rows(_SHAPE, 'run_states')
    ],
)
def test_each_stored_run_state_is_read_as_its_state_by_the_client(row: Row) -> None:
    name = _text(row, 'name')
    expected = WorkflowRunStateCode.ENDED if name in _END_STATES else WorkflowRunStateCode(name)
    assert _workflow_state_enum(name) is expected


def test_quarantine_reasons_of_the_client_are_the_stored_ones() -> None:
    stored = {_text(row, 'name') for row in _rows(_SHAPE, 'quarantine_reasons')}
    assert {member.value for member in QuarantineReason} == stored


# --------------------------------------------------------------------------------------------------------------
# event_wire/vectors.json: each feed event the core writes decodes to the event of its tag.
# --------------------------------------------------------------------------------------------------------------
_EVENT_WIRE = _load('event_wire/vectors.json')

_EVENT_CLASS_OF_TAG: Final[dict[tuple[str, str], str]] = {
    ('TaskRun', 'Sent'): 'TaskRunSentEvent',
    ('TaskRun', 'Ended'): 'TaskRunEndedEvent',
    ('TaskRun', 'AttemptSuperseded'): 'AttemptSupersededEvent',
    ('WorkflowRun', 'Started'): 'WorkflowRunStartedEvent',
    ('WorkflowRun', 'SignalAccepted'): 'SignalAcceptedEvent',
    ('WorkflowRun', 'EndRequested'): 'EndRequestedEvent',
    ('WorkflowRun', 'SignalConsumed'): 'SignalConsumedEvent',
    ('WorkflowRun', 'WakeUpEnded'): 'WakeUpEndedEvent',
    ('WorkflowRun', 'Ended'): 'WorkflowRunEndedEvent',
    ('WorkflowRun', 'StateChanged'): 'WorkflowRunStateChangedEvent',
    ('WorkflowRun', 'Quarantined'): 'WorkflowRunQuarantinedEvent',
    ('WorkflowRun', 'CommandApplied'): 'CommandAppliedEvent',
    ('WorkflowRun', 'EndHookNotStarted'): 'EndHookNotStartedEvent',
    ('WorkflowRun', 'StepRecorded'): 'StepRecordedEvent',
    ('WorkflowRun', 'ChildStepKeptRunning'): 'ChildStepKeptRunningEvent',
    ('WorkflowRun', 'SignalNotConsumedAtEnd'): 'SignalNotConsumedAtEndEvent',
    ('WorkflowRun', 'DuplicateInboxItemDropped'): 'DuplicateInboxItemDroppedEvent',
    ('WorkflowRun', 'VersionMoved'): 'VersionMovedEvent',
    ('WorkflowRun', 'VersionMoveRefused'): 'VersionMoveRefusedEvent',
}
_EVENT_CLASS_OF_FEED_TAG: Final[dict[str, str]] = {
    'ChildProcessIncident': 'ChildProcessIncidentEvent',
    'ScheduleFireRefused': 'ScheduleFireRefusedEvent',
    'HeldCallRefused': 'HeldCallRefusedEvent',
    'TaskPlacementChanged': 'TaskPlacementChangedEvent',
}


def _expected_event_class(wire: list[object]) -> str:
    assert wire[0] == 'FeedNotice'
    feed = _as_list(wire[1])
    tag = _as_text(feed[0])
    if tag in _EVENT_CLASS_OF_FEED_TAG:
        return _EVENT_CLASS_OF_FEED_TAG[tag]
    inner = _as_list(feed[1])
    return _EVENT_CLASS_OF_TAG[(tag, _as_text(inner[0]))]


@pytest.mark.parametrize('vector', _rows(_EVENT_WIRE, 'vectors'), ids=lambda row: _text(row, 'name'))
def test_each_feed_event_vector_decodes_to_the_event_of_its_tag(vector: Row) -> None:
    wire = _as_list(vector['wire'])
    decoded = decode_feed_event_raw(wire)
    assert type(decoded).__name__ == _expected_event_class(wire)
    feed = _as_list(wire[1])
    if feed[0] in ('TaskRun', 'WorkflowRun'):
        subject = _as_list(feed[1])[1]
        assert cast('Any', decoded).run_id._uuid == UUID(_as_text(subject))  # SAFETY: the decoded feed event is of a class that has a `run_id` with a `_uuid`; the tag test above checks the class


def test_every_feed_event_tag_of_the_vectors_is_known_here() -> None:
    for vector in _rows(_EVENT_WIRE, 'vectors'):
        _expected_event_class(_as_list(vector['wire']))


# --------------------------------------------------------------------------------------------------------------
# schedule_pattern/pattern_texts.json: the core's fire times need a text that the core's own reader accepts.
# --------------------------------------------------------------------------------------------------------------
_PATTERNS = _load('schedule_pattern/pattern_texts.json')


@pytest.mark.parametrize('row', _cases('schedule_pattern', _rows(_PATTERNS, 'patterns')))
def test_each_pattern_text_is_read_by_the_client_core_binding(row: Row) -> None:
    # SAFETY: the test pins the core binding's schedule fire-time reader; no public name exposes it
    import perennial._core as core_mod

    start = int(dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc).timestamp() * 1_000_000)
    end = start + 3 * 24 * 3600 * 1_000_000
    times = core_mod.schedule_fire_times(_text(row, 'text'), 'UTC', start, end, 5)
    assert all(isinstance(fire, int) for fire in times)
    assert all(math.isfinite(fire) for fire in times)
