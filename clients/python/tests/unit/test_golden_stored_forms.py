"""Every vector of the core's golden fixtures that the Python client decodes, decoded and compared.

The fixtures are in `core/tests/fixtures/` (`stored_forms/`, `stored_forms_v57/`, `event_wire/`,
`schedule_pattern/`). The core's own tests write or check each vector; this file reads the same files and decodes
each with the client's decoders:

- a stored value text: `parse_json_bytes` and `decode_parsed` (what `decode_bytes` runs);
- a stored error (code, message, data): `decode_error_outcome`;
- the codec header of stored data: `_unwrap_stored_bytes`;
- a feed event wire value: `decode_feed_event_raw`;
- the stored code names: the client enums.

A vector that the client decodes to another value is a client bug. Each one is listed in `KNOWN_DRIFT` with its
reason and runs as a strict xfail, so the fix of the client turns the row red until the entry is removed.

The forms that no client decodes have no test here: `task_options.json` and `trace_carrier.json` (the core reads
and writes them), `feed_packed_v57.json` (the database function `horsies_feed_event` writes them; the core reads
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
from typing import Any, Final, cast
from uuid import UUID

import pytest

from horsies import HorsiesDefect
from horsies._catalog import events as ev
from horsies._catalog.catalog import QuarantineReason, WorkflowRunStateCode
from horsies._outcomes import NotCompleted
from horsies._reasons import SystemFailure
from horsies._runs import EncodedError
from horsies._outcomes import Err, Ok
from horsies.core.codec import (
    decode_error_outcome,
    decode_parsed,
    parse_json_bytes,
)
from horsies.core.durable import _unwrap_stored_bytes, _workflow_state_enum
from horsies.core.events_conv import decode_feed_event_raw

FIXTURES: Final[Path] = Path(__file__).resolve().parents[4] / 'core' / 'tests' / 'fixtures'
ENDED_AT: Final[dt.datetime] = dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc)

type Row = dict[str, object]


def _unwrap(result: Ok[Any] | Err[Any]) -> Any:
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
    'schedule_pattern::cron_by_weekday': 'the text is 277 bytes; schedule_fire_times of the core refuses a pattern text above 255 bytes',
    'schedule_pattern::cron_either_day': 'the text is 275 bytes; schedule_fire_times of the core refuses a pattern text above 255 bytes',
    'schedule_pattern::cron_both_days': 'the text is 258 bytes; schedule_fire_times of the core refuses a pattern text above 255 bytes',
}
_UNKNOWN_BUILT_IN_CODE: Final[str] = (
    'the engine writes this code and the client has no member for it: the client reads it as UNHANDLED_EXCEPTION'
)
_CODES_WITHOUT_CLIENT_MEMBER: Final[frozenset[str]] = frozenset({
    'DATABASE_ERROR', 'WORKER_CRASHED', 'START_REFUSED', 'RESULT_DESERIALIZATION_ERROR', 'RUN_OUTPUT_SKIPPED',
    'RUN_ENQUEUE_FAILED', 'CHILD_GRAPH_DEPTH_LIMIT_REACHED', 'CHILD_GRAPH_LOAD_FAILED', 'RUN_RECOVERY_LIMIT_REACHED',
    'RUN_START_INCOMPLETE', 'RUN_EXPIRED', 'WORKER_SERIALIZATION_ERROR', 'CHILD_RUN_FAILED',
    'VALUE_TOO_LARGE_TO_RECORD', 'VALUE_TOO_LARGE_TO_PUBLISH',
})


def _load(relative: str) -> dict[str, object]:
    document: object = json.loads((FIXTURES / relative).read_text(encoding='utf-8'))
    assert isinstance(document, dict), f'{relative} is not a JSON object'
    return cast('dict[str, object]', document)


def _rows(document: dict[str, object], key: str) -> list[Row]:
    listed = document[key]
    assert isinstance(listed, list), f'{key} is not a list'
    found: list[Row] = []
    for row in cast('list[object]', listed):
        assert isinstance(row, dict), f'a row of {key} is not an object'
        found.append(cast('Row', row))
    return found


def _text(row: Row, key: str) -> str:
    value = row[key]
    assert isinstance(value, str), f'{key} is not a string'
    return value


def _error_code_of(row: Row) -> str | None:
    """The built-in code that the client has no member for, of the error of a vector (`None`: none)."""
    error = row.get('err', row.get('error'))
    match error:
        case {'error_code': {'built_in': str() as code}} if code in _CODES_WITHOUT_CLIENT_MEMBER:
            return code
    match row.get('code'):
        case str() as code if code in _CODES_WITHOUT_CLIENT_MEMBER:
            return code
    return None


def _cases(file_key: str, rows: list[Row]) -> list[Any]:
    """The pytest params of `rows`: the vector name as id, a strict xfail for a known drift."""
    params: list[Any] = []
    for row in rows:
        name = _text(row, 'name')
        reason = KNOWN_DRIFT.get(f'{file_key}::{name}')
        if reason is None and _error_code_of(row) is not None:
            reason = f'{_error_code_of(row)}: {_UNKNOWN_BUILT_IN_CODE}'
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
        case _:
            raise AssertionError(f'unknown vector type {type_name!r}')


def _expected(type_name: str, notation: object) -> object:
    match type_name:
        case 'none' | 'bool' | 'str' | 'json':
            return notation
        case 'i64' | 'u64' | 'i128' | 'u128' | 'big_int':
            return int(cast('str', notation))
        case 'f64':
            return float(cast('str', notation))
        case 'datetime_utc' | 'datetime_offset' | 'datetime_naive':
            return dt.datetime.fromisoformat(cast('str', notation))
        case 'date':
            return dt.date.fromisoformat(cast('str', notation))
        case 'time':
            return dt.time.fromisoformat(cast('str', notation))
        case 'uuid':
            return UUID(cast('str', notation))
        case 'decimal':
            return Decimal(cast('str', notation))
        case 'bytes':
            return cast('str', notation).encode('utf-8')
        case 'str_enum':
            return Color(cast('str', notation))
        case 'int_enum':
            return Level(int(cast('str', notation)))
        case 'optional_i64':
            return None if notation is None else int(cast('str', notation))
        case 'list_i64':
            return [int(item) for item in cast('list[str]', notation)]
        case 'map_str_i64':
            return {key: int(item) for key, item in cast('dict[str, str]', notation).items()}
        case 'record_order':
            fields = cast('dict[str, str]', notation)
            return Order(id=int(fields['id']), amount=float(fields['amount']))
        case _:
            raise AssertionError(f'unknown vector type {type_name!r}')


def _assert_same_value(got: object, expected: object, what: str) -> None:
    assert type(got) is type(expected), f'{what}: decoded {type(got).__name__}, expected {type(expected).__name__}'
    if isinstance(expected, float):
        assert repr(got) == repr(expected), f'{what}: decoded {got!r}, expected {expected!r}'
    else:
        assert got == expected, f'{what}: decoded {got!r}, expected {expected!r}'


def _decode_typed(typed: Row, raw: object, what: str) -> None:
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
    assert isinstance(parsed, dict)
    members = cast('dict[str, object]', parsed)
    parameters = _rows(vector, 'parameters')
    assert list(members) == [_text(parameter, 'name') for parameter in parameters]
    for parameter in parameters:
        name = _text(parameter, 'name')
        _decode_typed(parameter, members[name], f'{_text(vector, "name")}.{name}')


@pytest.mark.parametrize('refused', _rows(_TASK_INPUT, 'typed_refused_texts'), ids=lambda row: _text(row, 'name'))
def test_task_input_text_that_does_not_fit_its_type_is_refused(refused: Row) -> None:
    if _text(refused, 'name') == 'unknown_member':
        pytest.skip('the input is one value; a member that no parameter names is not a decode of a type')
    parsed = _unwrap(parse_json_bytes(_text(refused, 'text').encode('utf-8')))
    assert isinstance(parsed, dict)
    members = cast('dict[str, object]', parsed)
    parameters = _rows(refused, 'parameters')
    assert any(
        _refuses(_text(parameter, 'type'), members[_text(parameter, 'name')]) for parameter in parameters
    )


def _refuses(type_name: str, raw: object) -> bool:
    return isinstance(decode_parsed(raw, _annotation(type_name)), Err)


# --------------------------------------------------------------------------------------------------------------
# stored_forms/result_envelope.json and error_data.json: the client reads the ok value, or code, message, data.
# --------------------------------------------------------------------------------------------------------------
def _error_data_bytes(data: object) -> bytes | None:
    if data is None:
        return None
    return json.dumps(data, separators=(',', ':'), ensure_ascii=False).encode('utf-8')


def _check_decoded_error(error: Row, stored_data: object) -> None:
    """Decode (code, message, data) of a vector's error and check what the client gives back."""
    notation = cast('dict[str, object]', error['error_code'])
    message = cast('str | None', error['message'])
    data = stored_data if stored_data is not None else error['data']
    code = cast('str', notation['built_in'] if 'built_in' in notation else notation['user'])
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
        assert json.loads(outcome.data.text) == data
        return
    assert isinstance(outcome, NotCompleted), f'{code}: decoded {outcome!r}'
    reason = cast('Any', outcome.reason)
    assert reason.code.value == code, f'the client reads the code {code} as {reason.code!r}'
    if isinstance(reason, SystemFailure):
        assert reason.detail == message


_RESULT_ENVELOPE = _load('stored_forms/result_envelope.json')


@pytest.mark.parametrize('vector', _cases('result_envelope', _rows(_RESULT_ENVELOPE, 'vectors')))
def test_result_envelope_ok_value_or_error_decodes(vector: Row) -> None:
    parsed = _unwrap(parse_json_bytes(_text(vector, 'text').encode('utf-8')))
    assert isinstance(parsed, dict)
    envelope = cast('dict[str, object]', parsed)
    match vector:
        case {'ok': dict() as ok}:
            _decode_typed(cast('Row', ok), envelope['ok'], _text(vector, 'name'))
        case {'err': dict() as error}:
            stored = vector.get('stored_data')
            _check_decoded_error(cast('Row', error), stored)
        case _:
            raise AssertionError(f'{_text(vector, "name")}: a vector holds ok or err')


_ERROR_DATA = _load('stored_forms/error_data.json')


@pytest.mark.parametrize('vector', _cases('error_data', _rows(_ERROR_DATA, 'vectors')))
def test_error_data_decodes_with_its_code(vector: Row) -> None:
    error = cast('Row', vector['error'])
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

    def encode(self, plain: bytes, ctx: object) -> bytes:
        return plain

    def decode(self, stored: bytes, ctx: object) -> bytes:
        return stored


@pytest.mark.parametrize('vector', _cases('result_envelope_v57', _rows(_ENVELOPE_V57, 'vectors')))
def test_step_end_envelope_code_message_and_data_decode(vector: Row) -> None:
    from horsies import CodecRole
    from horsies._catalog.catalog import CallName

    code = _text(vector, 'code')
    message = cast('str | None', vector['message'])
    stored_hex = cast('str | None', vector['data_stored_hex'])
    data: bytes | None = None
    if stored_hex is not None:
        raw = bytes.fromhex(stored_hex)
        unwrapped = _unwrap_stored_bytes(
            raw,
            role=CodecRole.ERROR_DATA,
            root=cast('Any', None),
            value_codec=cast('Any', _BodyCodec()),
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
    outcome = _unwrap(decode_error_outcome(code, message, data, {}, ended_at=ENDED_AT))
    assert isinstance(outcome, NotCompleted), f'{code}: decoded {outcome!r}'
    reason = cast('Any', outcome.reason)
    assert reason.code.value == code, f'the client reads the code {code} as {reason.code!r}'
    if isinstance(reason, SystemFailure):
        assert reason.detail == message


def test_stored_value_with_a_codec_frame_and_no_codec_is_a_defect() -> None:
    from horsies import CodecRole
    from horsies._catalog.catalog import CallName

    framed = bytes.fromhex('017f7e7d')
    with pytest.raises(HorsiesDefect):
        _unwrap_stored_bytes(
            framed, role=CodecRole.ERROR_DATA, root=cast('Any', None), value_codec=None, call=CallName.WAIT
        )


# --------------------------------------------------------------------------------------------------------------
# stored_forms_v57/workflow_shape_v57.json: the names of the stored codes.
# --------------------------------------------------------------------------------------------------------------
_SHAPE = _load('stored_forms_v57/workflow_shape_v57.json')
_END_STATES: Final[frozenset[str]] = frozenset({'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'})
"""The four stored run states of an ended run: a client reads each as `WorkflowRunStateCode.ENDED`."""

_STEP_KIND_NAMES: Final[frozenset[str]] = frozenset(cast('tuple[str, ...]', ev.StepKindNotice.__value__.__args__))  # type: ignore[attr-defined]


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
    ('WorkflowRun', 'ChildStepReleased'): 'ChildStepReleasedEvent',
    ('WorkflowRun', 'SignalNotConsumedAtEnd'): 'SignalNotConsumedAtEndEvent',
    ('WorkflowRun', 'DuplicateInboxItemDropped'): 'DuplicateInboxItemDroppedEvent',
    ('WorkflowRun', 'VersionMoved'): 'VersionMovedEvent',
    ('WorkflowRun', 'VersionMoveRefused'): 'VersionMoveRefusedEvent',
}
_EVENT_CLASS_OF_FEED_TAG: Final[dict[str, str]] = {
    'ChildProcessIncident': 'ChildProcessIncidentEvent',
    'ScheduleFireRefused': 'ScheduleFireRefusedEvent',
}


def _expected_event_class(wire: list[object]) -> str:
    assert wire[0] == 'FeedNotice'
    feed = cast('list[object]', wire[1])
    tag = cast('str', feed[0])
    if tag in _EVENT_CLASS_OF_FEED_TAG:
        return _EVENT_CLASS_OF_FEED_TAG[tag]
    inner = cast('list[object]', feed[1])
    return _EVENT_CLASS_OF_TAG[(tag, cast('str', inner[0]))]


@pytest.mark.parametrize('vector', _rows(_EVENT_WIRE, 'vectors'), ids=lambda row: _text(row, 'name'))
def test_each_feed_event_vector_decodes_to_the_event_of_its_tag(vector: Row) -> None:
    wire = cast('list[object]', vector['wire'])
    decoded = decode_feed_event_raw(wire)
    assert type(decoded).__name__ == _expected_event_class(wire)
    feed = cast('list[object]', wire[1])
    if feed[0] in ('TaskRun', 'WorkflowRun'):
        subject = cast('list[object]', feed[1])[1]
        assert cast('Any', decoded).run._uuid == UUID(cast('str', subject))


def test_every_feed_event_tag_of_the_vectors_is_known_here() -> None:
    for vector in _rows(_EVENT_WIRE, 'vectors'):
        _expected_event_class(cast('list[object]', vector['wire']))


# --------------------------------------------------------------------------------------------------------------
# schedule_pattern/pattern_texts.json: the core's fire times need a text that the core's own reader accepts.
# --------------------------------------------------------------------------------------------------------------
_PATTERNS = _load('schedule_pattern/pattern_texts.json')


@pytest.mark.parametrize('row', _cases('schedule_pattern', _rows(_PATTERNS, 'patterns')))
def test_each_pattern_text_is_read_by_the_client_core_binding(row: Row) -> None:
    from horsies import _core

    start = int(dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc).timestamp() * 1_000_000)
    end = start + 3 * 24 * 3600 * 1_000_000
    times = _core.schedule_fire_times(_text(row, 'text'), 'UTC', start, end, 5)
    assert all(isinstance(fire, int) for fire in times)
    assert all(math.isfinite(fire) for fire in times)
