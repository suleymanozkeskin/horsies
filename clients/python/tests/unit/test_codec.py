"""Unit tests for the strict JSON wire codec, wire-type checker, error decoding, hooks, and ValueCodec."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from typing import Annotated, Any, cast, Generic, Literal, Never, NewType, NotRequired, Required, TypedDict, TypeGuard, TypeVar

import pytest

import perennial

import perennial.sets
from perennial import (
    AsyncAttempt,
    Completed,
    NotCompleted,
    Attempt,
    BuiltInCode,
    CancelCause,
    Cancelled,
    CodecContext,
    CodecHeldCallRoot,
    CodecScheduleRoot,
    DeadlineCause,
    DeadlinePassed,
    EndJoinNotMet,
    Err,
    GraphBuilder,
    GraphEnd,
    GraphRunRef,
    PerennialDefect,
    InvalidCallCode,
    NodeSkipped,
    Ok,
    ChildProcessIncidentId,
    QuarantineId,
    RunEndHookInput,
    Signal,
    StepEndHookInput,
    StepEndKind,
    BuiltInFailure,
    TaskResult,
    TaskRunId,
    TaskRunRef,
    ValueCodec,
    WorkerId,
    WorkflowFailureCause,
    WorkflowRunId,
    DurableRunRef,
)
from perennial.sets import NodeOutcome
from perennial.core import codec as codec_module
from perennial.core.client_checks.union_forms import shared_json_forms
from perennial.core.codec import (
    MAX_STORED_JSON_DEPTH,
    encode_failed_outcome_error_data,
    cancelled_end,
    deadline_passed_end,
    NodeBindingPlaceholder,
    ValueCodecBridgeAdapter,
    check_wire_type,
    decode_bytes,
    decode_error_outcome,
    decode_parsed,
    encode_value,
    extract_callable_types,
    extract_declared_error_payload,
    extract_error_classes,
    extract_signal_reply_type,
    is_never_type,
    is_none_type,
    make_encoded_value,
    parse_iso_datetime,
    parse_json_bytes,
    to_json_native,
    unwrap_type,
)
from perennial.core.graph_mistake import GraphBuildMistake
from perennial.core.codec_failures import (
    BytesNotJson,
    CoreRefusedValue,
    DatetimeNotTimezoneAware,
    EncodeFailure,
    MemberMissing,
    MemberNotInType,
    NestingTooDeep,
    NoUnionBranch,
    NumberNotFinite,
    ObjectKeyNotText,
    TypeCannotCrossWire,
    ValueRefused,
    WrongJsonKind,
)
from tests.json_values import JsonObject

_T = TypeVar('_T')


def _value[T](result: Ok[T] | Err[object]) -> T:
    """The value of an `Ok`; any `Err` fails the test with its content."""
    assert isinstance(result, Ok), result
    return result.value


# SAFETY: the codec takes a value of any kind; this function stands in for an opaque Python function object and returns its input unchanged
def _plain_function(value: object) -> object:
    return value


# SAFETY: the codec takes a value or a target type of any kind (`object` in its own signature); the test passes each supported kind
def _enc(value: object) -> bytes:
    return _value(encode_value(value))


# kein-slop: ignore[no-any-returns, no-object-parameters] -- the decoded value has the type that the caller passes as `tp`; the codec takes a value or a target type of any kind (`object` in its own signature)
def _dec(raw: bytes, tp: object, **kw: Any) -> Any:
    return _value(decode_bytes(raw, tp, **kw))


# kein-slop: ignore[no-any-returns, no-object-parameters] -- the decoded value has the type that the caller passes as `tp`; the codec takes a value or a target type of any kind (`object` in its own signature)
def _dec_parsed(value: object, tp: object, **kw: Any) -> Any:
    return _value(decode_parsed(value, tp, **kw))


# kein-slop: ignore[no-any-returns] -- the decoded value has the type that the caller passes as `tp`; each call site states it
def _outcome(code: str, message: str | None, data: bytes | None, error_map: Mapping[str, type], **kw: Any) -> Any:
    return _value(decode_error_outcome(code, message, data, error_map, **kw))


# SAFETY: the codec takes a value or a target type of any kind (`object` in its own signature); the test passes each supported kind
def _payload(err: object) -> tuple[str, str | None, bytes | None]:
    return _value(extract_declared_error_payload(err))

UserId = NewType('UserId', str)
type ScoreAlias = int | str
type BoxAlias[T] = list[T]


class _Color(Enum):
    RED = 'red'
    BLUE = 'blue'


class _Priority(IntEnum):
    LOW = 1
    HIGH = 9


class _Channel(StrEnum):
    EMAIL = 'email'
    SMS = 'sms'


class _LineItem(TypedDict):
    sku: str
    qty: int


class _PartialNote(TypedDict, total=False):
    label: Required[str]
    comment: NotRequired[str]


@dataclass(frozen=True)
class _NestedAddress:
    city: str
    zip_code: str


@dataclass(frozen=True)
class _GenericBox(Generic[_T]):
    value: _T
    count: int = 1


@dataclass(frozen=True)
class _RichRecord:
    tag: Literal['v1']
    uid: uuid.UUID
    when: datetime
    day: date
    at: time
    amount: Decimal
    span: timedelta
    raw: bytes
    color: _Color
    prio: _Priority
    chan: _Channel
    items: tuple[_LineItem, ...]
    tags: frozenset[str]
    meta: dict[str, int]
    address: _NestedAddress
    note: str | None = None
    extras: list[int] = field(default_factory=list[int])


class _PaymentDeclined(perennial.Error, code='PAYMENT_DECLINED'):
    reason: str
    retryable: bool = False


class _RateLimited(perennial.Error, code='RATE_LIMITED'):
    retry_after_seconds: int


@perennial.signal('approve_sig', buffer_limit=4)
@dataclass(frozen=True)
class _ApproveSignal(Signal[bool]):
    approved: bool


@perennial.signal('ping_sig', buffer_limit=4)
@dataclass(frozen=True)
class _PingSignal(Signal):
    note: str


class _ErasingCodec(ValueCodec):
    def encode(self, data: bytes, context: CodecContext) -> bytes:
        _ = context
        return data

    def decode(self, data: bytes, context: CodecContext) -> bytes | None:
        _ = (data, context)
        return None


_SAMPLE_UUID = uuid.UUID('0195b77c-8a7a-7d00-9f1a-0000000000ab')
_SAMPLE_DT_UTC = datetime(2026, 6, 15, 12, 30, 45, 123456, tzinfo=timezone.utc)
_SAMPLE_DT_OFFSET = datetime(2026, 6, 15, 14, 30, 45, tzinfo=timezone(timedelta(hours=2)))
_SAMPLE_TID = TaskRunId(_SAMPLE_UUID)
_SAMPLE_WID = WorkflowRunId(_SAMPLE_UUID)
_SAMPLE_QID = QuarantineId(7, _SAMPLE_UUID)
_SAMPLE_WKID = WorkerId(12)


@pytest.mark.parametrize(
    ('value', 'tp'),
    [
        pytest.param(None, None, id='none'),
        pytest.param(True, bool, id='bool_true'),
        pytest.param(False, bool, id='bool_false'),
        pytest.param(0, int, id='int_zero'),
        pytest.param(-42, int, id='int_negative'),
        pytest.param(2**50, int, id='int_large'),
        pytest.param(3.25, float, id='float_finite'),
        pytest.param(-0.5, float, id='float_negative'),
        pytest.param('', str, id='str_empty'),
        pytest.param('hello world', str, id='str_ascii'),
        pytest.param('cafe\u0301 \U0001f40e', str, id='str_unicode_emoji'),
        pytest.param(b'', bytes, id='bytes_empty'),
        pytest.param(b'\x00\x01hello\xff', bytes, id='bytes_binary'),
        pytest.param(_SAMPLE_UUID, uuid.UUID, id='uuid'),
        pytest.param(Decimal('49.95'), Decimal, id='decimal_fraction'),
        pytest.param(Decimal('-0.00010'), Decimal, id='decimal_negative'),
        pytest.param(_SAMPLE_DT_UTC, datetime, id='datetime_utc'),
        pytest.param(_SAMPLE_DT_OFFSET, datetime, id='datetime_offset'),
        pytest.param(date(2026, 6, 15), date, id='date'),
        pytest.param(time(12, 30, 45, 500), time, id='time'),
        pytest.param(timedelta(seconds=90, microseconds=500), timedelta, id='timedelta_positive'),
        pytest.param(timedelta(0), timedelta, id='timedelta_zero'),
        pytest.param(_Color.RED, _Color, id='enum_str_value'),
        pytest.param(_Priority.HIGH, _Priority, id='int_enum'),
        pytest.param(_Channel.SMS, _Channel, id='str_enum'),
        pytest.param('v1', Literal['v1', 'v2'], id='literal_str'),
        pytest.param(2, Literal[1, 2, 3], id='literal_int'),
        pytest.param(True, Literal[True], id='literal_bool'),
        pytest.param(UserId('u-123'), UserId, id='newtype_str'),
        pytest.param(_SAMPLE_TID, TaskRunId, id='task_run_id'),
        pytest.param(_SAMPLE_WID, WorkflowRunId, id='workflow_run_id'),
        pytest.param(_SAMPLE_QID, QuarantineId, id='quarantine_id'),
        pytest.param(ChildProcessIncidentId(7), ChildProcessIncidentId, id='child_process_incident_id'),
        pytest.param(_SAMPLE_WKID, WorkerId, id='worker_id'),
    ],
)
# SAFETY: the parameter list holds values and target types of every supported scalar kind
def test_codec_scalar_round_trip(value: object, tp: object) -> None:
    """Every supported scalar, enum, literal, NewType, and ID round-trips through JSON wire bytes."""
    encoded = _enc(value)
    assert isinstance(encoded, bytes)
    decoded = _dec(encoded, tp)
    assert decoded == value


@pytest.mark.parametrize(
    ('value', 'tp'),
    [
        pytest.param([], list[int], id='list_empty'),
        pytest.param([1, 2, 3], list[int], id='list_ints'),
        pytest.param(('a', 1, True), tuple[str, int, bool], id='tuple_fixed'),
        pytest.param((1, 2, 3), tuple[int, ...], id='tuple_variadic'),
        pytest.param({'a': 1, 'b': 2}, dict[str, int], id='dict_str_int'),
        pytest.param({1, 2, 3}, set[int], id='set_ints'),
        pytest.param(frozenset({'x', 'y'}), frozenset[str], id='frozenset_str'),
        pytest.param({'sku': 'A1', 'qty': 3}, _LineItem, id='typed_dict_total'),
        pytest.param({'label': 'urgent'}, _PartialNote, id='typed_dict_not_required_omitted'),
        pytest.param({'label': 'urgent', 'comment': 'now'}, _PartialNote, id='typed_dict_not_required_present'),
        pytest.param(None, int | None, id='optional_none'),
        pytest.param(99, int | None, id='optional_some'),
        pytest.param(42, Annotated[int | str, 'meta'], id='annotated_union_int'),
        pytest.param('ok', Annotated[int | str, 'meta'], id='annotated_union_str'),
        pytest.param('hi', ScoreAlias, id='pep695_type_alias_str'),
        pytest.param(7, ScoreAlias, id='pep695_type_alias_int'),
        pytest.param([10, 20], BoxAlias[int], id='pep695_generic_alias'),
        pytest.param(_GenericBox(value='hello', count=3), _GenericBox[str], id='generic_dataclass_str'),
        pytest.param(_GenericBox(value=[1, 2], count=2), _GenericBox[list[int]], id='generic_dataclass_list'),
        pytest.param(_NestedAddress(city='Berlin', zip_code='10115'), _NestedAddress, id='dataclass_simple'),
        pytest.param(
            _RichRecord(
                tag='v1',
                uid=_SAMPLE_UUID,
                when=_SAMPLE_DT_UTC,
                day=date(2026, 6, 15),
                at=time(12, 30, 45),
                amount=Decimal('49.95'),
                span=timedelta(seconds=90, microseconds=500),
                raw=b'\x00\x01hello\xff',
                color=_Color.BLUE,
                prio=_Priority.LOW,
                chan=_Channel.EMAIL,
                items=({'sku': 'A1', 'qty': 2},),
                tags=frozenset({'fast', 'vip'}),
                meta={'attempts': 3},
                address=_NestedAddress(city='Berlin', zip_code='10115'),
                note=None,
                extras=[5, 6],
            ),
            _RichRecord,
            id='dataclass_rich_nested',
        ),
    ],
)
# SAFETY: the parameter list holds values and target types of every supported container kind
def test_codec_container_and_structured_round_trip(value: object, tp: object) -> None:
    """Every container, TypedDict, generic alias, Union, Annotated, and nested dataclass round-trips."""
    encoded = _enc(value)
    decoded = _dec(encoded, tp)
    assert decoded == value


def test_codec_task_and_workflow_run_refs_round_trip() -> None:
    """`TaskRunRef` and `DurableRunRef` serialize and decode with name and version intact."""
    tref = TaskRunRef[object, object, object](_SAMPLE_TID, 'pay')
    wref = DurableRunRef[object, object, object](_SAMPLE_WID, 'order', 2)
    assert _dec(_enc(tref), TaskRunRef[int, str, Never]) == tref
    assert _dec(_enc(wref), DurableRunRef[int, str, Never]) == wref


def test_the_json_form_of_a_run_ref_names_the_form_of_its_workflow() -> None:
    """The texts are stored: a change of one makes the stored inputs of an app unreadable."""
    run = _SAMPLE_WID.to_text()
    assert _enc(TaskRunRef[object, object, object](_SAMPLE_TID, 'pay')) == b'{"id":"%s","task_name":"pay"}' % _SAMPLE_TID.to_text().encode()
    for ref, form in (
        (DurableRunRef[object, object, object](_SAMPLE_WID, 'order', 2), 'DURABLE_FUNCTION'),
        (GraphRunRef[object, object](_SAMPLE_WID, 'order', 2), 'GRAPH'),
    ):
        written = f'{{"id":"{run}","form":"{form}","workflow_name":"order","workflow_version":2}}'
        assert _enc(ref) == written.encode()


@pytest.mark.parametrize(
    'ref',
    [
        TaskRunRef[object, object, object](_SAMPLE_TID, 'pay'),
        DurableRunRef[object, object, object](_SAMPLE_WID, 'order', 2),
        GraphRunRef[object, object](_SAMPLE_WID, 'order', 2),
        DurableRunRef.of_id(_SAMPLE_WID),
        GraphRunRef.of_id(_SAMPLE_WID),
    ],
    ids=['task', 'durable', 'graph', 'durable_of_an_id', 'graph_of_an_id'],
)
def test_any_run_ref_reads_back_as_the_ref_that_was_written(ref: perennial.AnyRunRef) -> None:
    assert _dec(_enc(ref), perennial.AnyRunRef) == ref
    assert shared_json_forms(perennial.AnyRunRef, subject='input') == []


def test_a_run_ref_of_the_other_form_is_refused() -> None:
    graph = decode_bytes(_enc(GraphRunRef[object, object](_SAMPLE_WID, 'order', 2)), DurableRunRef[int, str, Never])
    assert isinstance(graph, Err) and graph.error == ValueRefused('DurableRunRef', 'the form of a DurableRunRef is DURABLE_FUNCTION')
    durable = decode_bytes(_enc(DurableRunRef[object, object, object](_SAMPLE_WID, 'order', 2)), GraphRunRef[int, str])
    assert isinstance(durable, Err) and durable.error == ValueRefused('GraphRunRef', 'the form of a GraphRunRef is GRAPH')


def test_a_run_ref_value_without_its_definition_is_refused_not_read_with_an_empty_name() -> None:
    """A stored ref that names no task name, workflow name or workflow version is a refused read naming the missing
    member (`MemberMissing`): no empty fallback."""
    task_id = _SAMPLE_TID.to_text().encode()
    workflow_id = _SAMPLE_WID.to_text().encode()
    cases: list[tuple[bytes, object, str, str]] = [
        (b'{"id": "%s"}' % task_id, TaskRunRef[int, str, Never], 'TaskRunRef', 'task_name'),
        (
            b'{"id": "%s", "workflow_name": "order", "workflow_version": 2}' % workflow_id,
            DurableRunRef[int, str, Never],
            'DurableRunRef',
            'form',
        ),
        (
            b'{"id": "%s", "form": "DURABLE_FUNCTION", "workflow_version": 2}' % workflow_id,
            DurableRunRef[int, str, Never],
            'DurableRunRef',
            'workflow_name',
        ),
        (
            b'{"id": "%s", "form": "DURABLE_FUNCTION", "workflow_name": "order"}' % workflow_id,
            DurableRunRef[int, str, Never],
            'DurableRunRef',
            'workflow_version',
        ),
    ]
    for raw, target, owner, member in cases:
        result = decode_bytes(raw, target)
        assert isinstance(result, Err) and result.error == MemberMissing(owner, member), (raw, result)


@pytest.mark.parametrize(
    ('bad_value', 'failure'),
    [
        pytest.param(float('nan'), NumberNotFinite, id='nan_float'),
        pytest.param(float('inf'), NumberNotFinite, id='pos_inf_float'),
        pytest.param(float('-inf'), NumberNotFinite, id='neg_inf_float'),
        pytest.param(datetime(2026, 1, 1, 0, 0, 0), DatetimeNotTimezoneAware, id='naive_datetime'),
        pytest.param({1: 'bad'}, ObjectKeyNotText, id='int_dict_key'),
        pytest.param({(1, 2): 'bad'}, ObjectKeyNotText, id='tuple_dict_key'),
        pytest.param({None: 'bad'}, ObjectKeyNotText, id='none_dict_key'),
        pytest.param(complex(1, 2), TypeCannotCrossWire, id='complex_number'),
        pytest.param(object(), TypeCannotCrossWire, id='plain_object'),
        pytest.param(_plain_function, TypeCannotCrossWire, id='function_object'),
        pytest.param('\ud800', CoreRefusedValue, id='lone_high_surrogate'),
        pytest.param('\udfff', CoreRefusedValue, id='lone_low_surrogate'),
    ],
)
# SAFETY: the parameter list holds values of every kind that the codec must refuse
def test_codec_encode_strict_rejections(bad_value: object, failure: type[EncodeFailure]) -> None:
    """Strict encoder answers a named failure for non-finite floats, naive datetimes, non-str keys, lone surrogates and opaque objects."""
    result = encode_value(bad_value)
    assert isinstance(result, Err), result
    assert type(result.error) is failure, result


def test_codec_encode_rejects_circular_container() -> None:
    """A self-referential circular list ends at the depth bound with `NestingTooDeep`."""
    loop: list[object] = []
    loop.append(loop)
    result = encode_value(loop)
    assert isinstance(result, Err) and isinstance(result.error, NestingTooDeep), result


type _NestedLists = int | list[_NestedLists]


def test_codec_encode_rejects_excessive_nesting_depth() -> None:
    """A nested container past the maximum wire depth answers `NestingTooDeep`."""
    nested: _NestedLists = 1
    for _ in range(320):
        nested = [nested]
    result = encode_value(nested)
    assert isinstance(result, Err) and isinstance(result.error, NestingTooDeep), result


# `MAX_VALUE_JSON_DEPTH` of the core (core/model/src/core/codec/user_value.rs): the one definition of the value bound.
CORE_MAX_VALUE_LEVELS = 200


def _levels_of_empty_lists(levels: int) -> object:
    nested: object = []
    for _ in range(levels - 1):
        nested = [nested]
    return nested


def test_codec_encode_accepts_the_core_maximum_of_levels_and_refuses_one_more_in_the_client() -> None:
    """The client limit is the core limit (`MAX_VALUE_JSON_DEPTH`): level 200 passes, level 201 never reaches the core."""
    at_maximum = _levels_of_empty_lists(CORE_MAX_VALUE_LEVELS)
    assert encode_value(at_maximum) == Ok(b'[' * CORE_MAX_VALUE_LEVELS + b']' * CORE_MAX_VALUE_LEVELS)
    refused = encode_value(_levels_of_empty_lists(CORE_MAX_VALUE_LEVELS + 1))
    assert isinstance(refused, Err) and isinstance(refused.error, NestingTooDeep), refused
    assert refused.error.limit == CORE_MAX_VALUE_LEVELS


def _lists_around(leaf: int | _Color, levels: int) -> object:
    nested: object = leaf
    for _ in range(levels):
        nested = [nested]
    return nested


def test_codec_encode_counts_no_level_for_an_enum_value() -> None:
    """The core counts arrays and objects only: an enum member at the bottom of 200 levels is written."""
    result = encode_value(_lists_around(next(iter(_Color)), CORE_MAX_VALUE_LEVELS))
    assert isinstance(result, Ok), result


class _DeepData(perennial.Error, code='DEEP_DATA'):
    items: object


def test_declared_error_data_takes_one_level_less_than_a_value() -> None:
    """The core stores the data of an error inside the error object, so the data has at most 199 levels."""
    at_maximum = _DeepData(items=_lists_around(1, CORE_MAX_VALUE_LEVELS - 2))
    assert isinstance(extract_declared_error_payload(at_maximum), Ok)
    refused = extract_declared_error_payload(_DeepData(items=_lists_around(1, CORE_MAX_VALUE_LEVELS - 1)))
    assert isinstance(refused, Err) and isinstance(refused.error, NestingTooDeep), refused


# SAFETY: `value` is a test value of any type that the parametrized test gives to `encode_value`, which checks it.
def _in_an_input_object(value: object) -> object:
    return {'items': value}


@pytest.mark.parametrize(
    'holder',
    [
        pytest.param(_in_an_input_object, id='input_object'),
        pytest.param(Completed, id='node_outcome'),
    ],
)
def test_codec_encode_counts_the_object_around_a_value_as_one_level(holder: Callable[[object], object]) -> None:
    assert isinstance(encode_value(holder(_lists_around(1, CORE_MAX_VALUE_LEVELS - 1))), Ok)
    refused = encode_value(holder(_lists_around(1, CORE_MAX_VALUE_LEVELS)))
    assert isinstance(refused, Err) and isinstance(refused.error, NestingTooDeep), refused


@pytest.mark.parametrize(
    ('raw', 'tp'),
    [
        pytest.param(b'{not json', dict[str, str], id='malformed_json'),
        pytest.param(b'\xff\xfe', str, id='invalid_utf8'),
        pytest.param(_enc(True), int, id='bool_for_int'),
        pytest.param(_enc(1), bool, id='int_for_bool'),
        pytest.param(_enc('123'), int, id='str_for_int'),
        pytest.param(_enc(123), str, id='int_for_str'),
        pytest.param(_enc(1.5), int, id='float_for_int'),
        pytest.param(_enc('bad'), float, id='str_for_float'),
        pytest.param(_enc('not-a-uuid'), uuid.UUID, id='invalid_uuid_str'),
        pytest.param(_enc('not-a-decimal'), Decimal, id='invalid_decimal_str'),
        pytest.param(_enc('2026-01-01T00:00:00'), datetime, id='naive_iso_datetime'),
        pytest.param(_enc('bad-date'), date, id='invalid_date_str'),
        pytest.param(_enc('bad-time'), time, id='invalid_time_str'),
        pytest.param(_enc('purple'), _Color, id='unknown_enum_value'),
        pytest.param(_enc('v999'), Literal['v1', 'v2'], id='literal_mismatch'),
        pytest.param(_enc([1, 2]), tuple[int, int, int], id='tuple_wrong_length'),
        pytest.param(_enc('not-list'), list[int], id='str_for_list'),
        pytest.param(_enc([1, 2]), dict[str, int], id='list_for_dict'),
        pytest.param(_enc({'city': 'Berlin'}), _NestedAddress, id='dataclass_missing_required_field'),
        pytest.param(_enc({'sku': 'A'}), _LineItem, id='typed_dict_missing_required_key'),
        pytest.param(_enc(123), _NestedAddress, id='scalar_for_dataclass'),
        pytest.param(_enc('tr_invalid'), TaskRunId, id='invalid_task_run_id'),
        pytest.param(_enc('wr_invalid'), WorkflowRunId, id='invalid_workflow_run_id'),
        pytest.param(_enc('qr_invalid'), QuarantineId, id='invalid_quarantine_id'),
        pytest.param(_enc('wk_invalid'), WorkerId, id='invalid_worker_id'),
        pytest.param(_enc('ci_invalid'), ChildProcessIncidentId, id='invalid_child_process_incident_id'),
    ],
)
# SAFETY: the parameter list holds target types of every kind that the codec must refuse
def test_codec_decode_strict_rejections(raw: bytes, tp: object) -> None:
    """Strict decoder rejects malformed JSON, invalid UTF-8, type mismatches, and missing required fields."""
    result = decode_bytes(raw, tp)
    assert isinstance(result, Err), result
    assert isinstance(result.error, (BytesNotJson, WrongJsonKind, MemberMissing, ValueRefused, NoUnionBranch, MemberNotInType)), result


def test_codec_json_helpers_and_type_predicates() -> None:
    """Helper functions (`parse_json_bytes`, `to_json_native`, `make_encoded_value`, `parse_iso_datetime`, predicates)."""
    assert _value(parse_json_bytes(b'{"a":1}')) == {'a': 1}
    assert _value(to_json_native({'k': [1, True, None]})) == {'k': [1, True, None]}
    ev = make_encoded_value(b'{"ok":true}')
    assert ev.text == '{"ok":true}'
    assert ev.size_bytes == 11
    dt = _value(parse_iso_datetime('2026-06-15T12:30:45Z'))
    assert dt == datetime(2026, 6, 15, 12, 30, 45, tzinfo=timezone.utc)
    assert is_never_type(Never) is True
    assert is_never_type(int) is False
    assert is_none_type(None) is True
    assert is_none_type(type(None)) is True
    assert is_none_type(int) is False
    assert unwrap_type(Annotated[int, 'tag']) is int
    assert unwrap_type(UserId) is str
    assert unwrap_type(ScoreAlias) == (int | str)


def test_codec_node_binding_placeholder_rejected_outside_graph_input() -> None:
    """`NodeBindingPlaceholder` raises `NODE_VALUE_USED_OUTSIDE_INPUT` if serialized directly."""
    ph = NodeBindingPlaceholder(kind='value', node_id='first', builder_id=1)
    with pytest.raises(GraphBuildMistake, match='NODE_VALUE_USED_OUTSIDE_INPUT'):
        to_json_native({'x': ph})


def test_codec_graph_node_outcome_union_decoding() -> None:
    """`NodeOutcome[T, E]` decodes `Ok`, declared `Err`, `Cancelled`, and `NodeSkipped`."""
    err_map = extract_error_classes(_PaymentDeclined | _RateLimited)
    tp = NodeOutcome[_NestedAddress, _PaymentDeclined | _RateLimited]

    ok_val = _dec_parsed({'kind': 'ok', 'value': {'city': 'Paris', 'zip_code': '75001'}}, tp, error_map=err_map)
    assert ok_val == Completed(_NestedAddress(city='Paris', zip_code='75001'))

    err_val = _dec_parsed(
        {'kind': 'err', 'code': 'PAYMENT_DECLINED', 'data': {'reason': 'limit', 'retryable': False}},
        tp,
        error_map=err_map,
    )
    assert err_val == _PaymentDeclined(reason='limit', retryable=False)

    cancel_val = _dec_parsed(
        {
            'kind': 'cancelled',
            'code': 'STEP_CANCELLED',
            'ended_at': '2026-01-02T03:04:05.000006Z',
            'cancel_cause': CancelCause.CANCELLED_BY_OPERATOR.value,
            'deadline_cause': None,
        },
        tp,
        error_map=err_map,
    )
    assert isinstance(cancel_val, NotCompleted)
    # SAFETY: the decoded cancelled node outcome is `NotCompleted` with a `Cancelled` reason
    cancel_not = cast('NotCompleted[Cancelled[CancelCause]]', cancel_val)
    assert isinstance(cancel_not.reason, Cancelled)
    assert cancel_not.reason.code is CancelCause.CANCELLED_BY_OPERATOR
    assert cancel_not.reason.ended_at == datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)

    skipped_val = _dec_parsed({'kind': 'skipped', 'node_id': 'n1'}, tp, error_map=err_map)
    assert isinstance(skipped_val, NotCompleted)
    # SAFETY: the decoded skipped node outcome is `NotCompleted` with a `NodeSkipped` reason
    skipped_not = cast('NotCompleted[NodeSkipped]', skipped_val)
    assert isinstance(skipped_not.reason, NodeSkipped)
    assert skipped_not.reason.node == 'n1'


def test_codec_released_graph_node_outcome_carries_its_child_run_and_release_time() -> None:
    """A `kept_running` node outcome decodes to `ChildStepKeptRunning` with its child run and the end time of its parent."""
    from perennial import ChildStepKeptRunning

    tp = NodeOutcome[_NestedAddress, _PaymentDeclined] | NotCompleted[ChildStepKeptRunning]
    child = uuid.UUID(int=0x5EED)
    released = _dec_parsed(
        {
            'kind': 'kept_running',
            'code': 'CHILD_STEP_KEPT_RUNNING',
            'node_id': 'child',
            'step_seq': 1,
            'child_run': str(child),
            'parent_ended_at': '2026-01-02T03:04:05.000006Z',
        },
        tp,
        error_map=extract_error_classes(_PaymentDeclined),
    )
    assert isinstance(released, NotCompleted)
    # SAFETY: the decoded released node outcome is `NotCompleted` with a `ChildStepKeptRunning` reason
    released_not = cast('NotCompleted[ChildStepKeptRunning]', released)
    assert isinstance(released_not.reason, ChildStepKeptRunning)
    assert released_not.reason.child == WorkflowRunId(child)
    assert released_not.reason.parent_ended_at == datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)
    with pytest.raises(perennial.PerennialDefect):
        _dec_parsed({'kind': 'kept_running', 'node_id': 'child', 'step_seq': 1}, tp, error_map={})


def test_codec_declared_errors_extraction_and_round_trip() -> None:
    """`@perennial.error` classes extract into `error_map` and round-trip through `decode_error_outcome`."""
    err_map = extract_error_classes(_PaymentDeclined | _RateLimited | Never)
    assert err_map == {'PAYMENT_DECLINED': _PaymentDeclined, 'RATE_LIMITED': _RateLimited}

    err = _PaymentDeclined(reason='insufficient_funds', retryable=False)
    code, _msg, data = _payload(err)
    assert code == 'PAYMENT_DECLINED'
    assert data is not None
    assert _outcome(code, None, data, err_map) == err


@pytest.mark.parametrize(
    ('code', 'message', 'data', 'expected_cls'),
    [
        pytest.param(BuiltInCode.TASK_TIMEOUT.value, 'timed out', None, BuiltInFailure, id='builtin_task_timeout'),
        pytest.param(BuiltInCode.UNHANDLED_EXCEPTION.value, 'boom', None, BuiltInFailure, id='builtin_unhandled_exception'),
        pytest.param(BuiltInCode.ATTEMPT_LOST_WITH_WORKER.value, 'lost', None, BuiltInFailure, id='builtin_worker_lost'),
        pytest.param(CancelCause.CANCELLED_BY_OPERATOR.value, None, None, Cancelled, id='cancel_by_operator'),
        pytest.param(CancelCause.CANCELLED_BY_RUN.value, None, None, Cancelled, id='cancel_by_run'),
        pytest.param(DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT.value, None, None, DeadlinePassed, id='deadline_before_attempt'),
        pytest.param(
            WorkflowFailureCause.END_JOIN_NOT_MET.value,
            None,
            _enc({'not_completed_node_ids': ['n2'], 'total_not_completed': 3}),
            EndJoinNotMet,
            id='workflow_end_join_not_met',
        ),
    ],
)
def test_codec_decode_error_outcome_variants(
    code: str, message: str | None, data: bytes | None, expected_cls: type[object]
) -> None:
    """Built-in failure codes, cancel causes, deadline causes, and `EndJoinNotMet` decode cleanly."""
    outcome = _outcome(code, message, data, {}, ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc))
    assert isinstance(outcome, NotCompleted)
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class the assertions below narrow
    assert isinstance(reason, expected_cls)
    if isinstance(reason, EndJoinNotMet):
        assert reason.not_completed == ('n2',)
        assert reason.total == 3


def test_codec_decodes_a_nested_returned_failed_outcome_cause_into_the_typed_reason() -> None:
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': 'FailedOutcomeReturned',
        'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'message': 'outer text',
        'data_text': None,
        'ended_at_micros': None,
        'cause': {
            'v': 1,
            'kind': 'FAILED_OUTCOME',
            'outcome': 'FailedOutcomeWithCause',
            'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
            'message': 'inner text',
            'data_text': None,
            'ended_at_micros': None,
            'cause': {
                'v': 1,
                'kind': 'DECLARED_ERROR',
                'outcome': 'ReturnedDeclaredError',
                'code': 'WHY',
                'message': None,
                'data_text': json.dumps({'reason': 'nested'}),
                'ended_at_micros': None,
                'cause': None,
            },
        },
    }
    outcome = _outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer text',
        json.dumps(envelope).encode(),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(outcome, NotCompleted)
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class the assertions below narrow
    assert isinstance(reason, perennial.FailedOutcomeReturned)
    assert reason.detail == 'outer text'
    nested = reason.cause
    assert isinstance(nested, perennial.FailedOutcomeWithCause)
    assert nested.detail == 'outer text'
    middle = nested.cause
    assert isinstance(middle, perennial.FailedOutcomeWithCause)
    assert middle.detail == 'inner text'
    innermost = middle.cause
    assert isinstance(innermost, perennial.ReturnedDeclaredError)
    assert innermost.code == 'WHY'
    assert innermost.data.text == json.dumps({'reason': 'nested'})


@dataclass(frozen=True)
class _CauseNeedsNumber:
    number: int


def test_codec_keeps_a_returned_declared_error_cause_whose_data_does_not_fit_its_class() -> None:
    """The cause keeps its data as encoded text: the class of the code is not applied to it here."""
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': 'FailedOutcomeReturned',
        'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'message': 'outer text',
        'data_text': None,
        'ended_at_micros': None,
        'cause': {
            'v': 1,
            'kind': 'DECLARED_ERROR',
            'outcome': 'ReturnedDeclaredError',
            'code': 'NEEDS_NUMBER',
            'message': None,
            'data_text': json.dumps({'reason': 'not a number'}),
            'ended_at_micros': None,
            'cause': None,
        },
    }

    outcome = _outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer text',
        json.dumps(envelope).encode(),
        {'NEEDS_NUMBER': _CauseNeedsNumber},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )

    assert isinstance(outcome, NotCompleted)
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class the assertions below narrow
    assert isinstance(reason, perennial.FailedOutcomeReturned)
    wrapped = reason.cause
    assert isinstance(wrapped, perennial.FailedOutcomeWithCause)
    nested = wrapped.cause
    assert isinstance(nested, perennial.ReturnedDeclaredError)
    assert nested.code == 'NEEDS_NUMBER'
    assert nested.data.text == json.dumps({'reason': 'not a number'})


def test_codec_decodes_a_returned_outcome_whose_reason_is_an_invalid_call() -> None:
    """A body that returned the NotSent of a refused send: the cause holds the InvalidCall code of that reason."""
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': 'NotSent',
        'code': InvalidCallCode.COUNT_OUT_OF_RANGE.value,
        'message': 'priority 1000 is out of range',
        'data_text': None,
        'ended_at_micros': None,
        'cause': None,
    }
    outcome = _outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'the code returned the failed outcome NotSent (COUNT_OUT_OF_RANGE) of the call SEND',
        json.dumps(envelope).encode(),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(outcome, NotCompleted)
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class the assertions below narrow
    assert isinstance(reason, perennial.FailedOutcomeReturned)
    cause = reason.cause
    assert isinstance(cause, perennial.FailedOutcome)
    assert cause.code is InvalidCallCode.COUNT_OUT_OF_RANGE
    assert cause.detail == 'priority 1000 is out of range'


CODES_OF_SPLIT_CAUSES: list[Any] = [
    pytest.param('NotSent', perennial.DeployCode.WAKE_UP_ROUTE_NOT_REGISTERED, id='wake-up-route-not-registered'),
    pytest.param('NotSent', perennial.DeployCode.TASK_NOT_QUEUED, id='task-not-queued'),
    pytest.param('NotSent', InvalidCallCode.SIGNAL_NAME_RESERVED, id='signal-name-reserved'),
    pytest.param('NotSent', InvalidCallCode.WINDOW_ENDS_BEFORE_START, id='window-ends-before-start'),
    pytest.param('NotSent', InvalidCallCode.BATCH_EMPTY, id='batch-empty'),
    pytest.param('NotSent', InvalidCallCode.QUEUE_NAME_INVALID, id='queue-name-invalid'),
    pytest.param('NotSent', InvalidCallCode.CALL_STORAGE_MISMATCH, id='call-storage-mismatch'),
    pytest.param('NotSent', InvalidCallCode.INPUT_NOT_JSON, id='input-not-json'),
    pytest.param('NotSent', InvalidCallCode.ID_GENERATION_FAILED, id='id-generation-failed'),
]


@pytest.mark.parametrize(('outcome_name', 'code'), CODES_OF_SPLIT_CAUSES)
def test_codec_decodes_a_returned_outcome_whose_code_is_one_of_the_codes_that_split_a_merged_cause(
    outcome_name: str, code: perennial.DeployCode | InvalidCallCode
) -> None:
    """Each code that the core now gives to its own cause is a member of the public enum, and a stored returned
    outcome that carries it decodes to that member."""
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': outcome_name,
        'code': code.value,
        'message': 'the cause of the refusal',
        'data_text': None,
        'ended_at_micros': None,
        'cause': None,
    }
    outcome = _outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        f'the code returned the failed outcome {outcome_name} ({code.value}) of the call SEND',
        json.dumps(envelope).encode(),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(outcome, NotCompleted)
    reason = cast('Any', outcome).reason  # SAFETY: the decode gives a `NotCompleted` whose reason class the assertions below narrow
    assert isinstance(reason, perennial.FailedOutcomeReturned)
    cause = reason.cause
    assert isinstance(cause, perennial.FailedOutcome)
    assert cause.code is code
    assert cause.detail == 'the cause of the refusal'


@pytest.mark.parametrize(
    ('end_kind', 'end_cause', 'outcome', 'expected_end'),
    [
        pytest.param('COMPLETED', None, {'value': {'city': 'Rome', 'zip_code': '00100'}}, Completed(_NestedAddress(city='Rome', zip_code='00100')), id='run_hook_completed'),
        pytest.param(
            'FAILED',
            None,
            {'code': 'PAYMENT_DECLINED', 'data': {'reason': 'card', 'retryable': True}},
            _PaymentDeclined(reason='card', retryable=True),
            id='run_hook_declared_err',
        ),
        pytest.param(
            'CANCELLED',
            {'code': CancelCause.CANCELLED_BY_OPERATOR.value},
            None,
            cancelled_end(CancelCause.CANCELLED_BY_OPERATOR, _SAMPLE_DT_UTC),
            id='run_hook_cancelled',
        ),
        pytest.param(
            'DEADLINE_PASSED',
            {'code': DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT.value},
            None,
            deadline_passed_end(DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, _SAMPLE_DT_UTC),
            id='run_hook_deadline_passed',
        ),
    ],
)
def test_codec_run_end_hook_input_decode(
    # SAFETY: the parameters are parsed wire pieces (end cause, outcome, expected end) of different shapes per end kind
    end_kind: str, end_cause: object, outcome: object, expected_end: object
) -> None:
    """`RunEndHookInput[In, T, E]` decodes every terminal end kind cleanly."""
    err_map = extract_error_classes(_PaymentDeclined)
    wire = {
        'run_id': str(_SAMPLE_UUID),
        'workflow_name': 'order',
        'workflow_version': 1,
        'form': 'DURABLE_FUNCTION',
        'end_kind': end_kind,
        'end_cause': end_cause,
        'outcome': outcome,
        'input': {'city': 'Paris', 'zip_code': '75001'},
        'ended_at': _SAMPLE_DT_UTC.isoformat(),
    }
    decoded = _dec_parsed(
        wire,
        RunEndHookInput[_NestedAddress, _NestedAddress, _PaymentDeclined],
        error_map=err_map,
    )
    assert isinstance(decoded, RunEndHookInput)
    # SAFETY: the decoded value is the run end hook input with the types that the decoder was given
    hook_input = cast('RunEndHookInput[_NestedAddress, _NestedAddress, _PaymentDeclined]', decoded)
    assert hook_input.input == _NestedAddress(city='Paris', zip_code='75001')
    assert hook_input.end == expected_end


def test_codec_step_end_hook_input_decode() -> None:
    """`StepEndHookInput[In, T, E]` decodes step state, step end kind, and typed outcome."""
    err_map = extract_error_classes(_PaymentDeclined)
    wire = {
        'run_id': str(_SAMPLE_UUID),
        'step_seq': 1,
        'step_state': 'SUCCEEDED',
        'input': {'city': 'Paris', 'zip_code': '75001'},
        'ended_at': _SAMPLE_DT_UTC.isoformat(),
        'outcome': {'value': {'city': 'Lyon', 'zip_code': '69001'}},
    }
    decoded = _dec_parsed(
        wire,
        StepEndHookInput[_NestedAddress, _NestedAddress, _PaymentDeclined],
        error_map=err_map,
    )
    assert isinstance(decoded, StepEndHookInput)
    # SAFETY: the decoded value is the step end hook input with the types that the decoder was given
    step_input = cast('StepEndHookInput[_NestedAddress, _NestedAddress, _PaymentDeclined]', decoded)
    assert step_input.end_kind is StepEndKind.COMPLETED
    assert step_input.end == Completed(_NestedAddress(city='Lyon', zip_code='69001'))


_REFUSED_START: JsonObject = {
    'run_id': str(_SAMPLE_UUID),
    'step_seq': 4,
    'step_state': 'FAILED',
    'work': {'kind': 'NO_RUN'},
    'ended_at': _SAMPLE_DT_UTC.isoformat(),
}
"""The hook input text of a step whose start was refused, with no input, cause and outcome."""


@pytest.mark.parametrize(
    ('code', 'end_cause', 'end_kind'),
    [
        ('RUN_LIMIT_FULL', {'kind': 'STORED_ERROR'}, StepEndKind.FAILED),
        ('CHILD_DEPTH_LIMIT_REACHED', {'kind': 'STORED_ERROR'}, StepEndKind.FAILED),
        (
            'DEADLINE_PASSED_BEFORE_ATTEMPT',
            {'kind': 'DEADLINE', 'code': 'DEADLINE_PASSED_BEFORE_ATTEMPT'},
            StepEndKind.DEADLINE_PASSED,
        ),
    ],
)
def test_the_hook_input_of_a_refused_start_has_the_input_and_the_end_of_the_step(
    code: str, end_cause: JsonObject, end_kind: StepEndKind
) -> None:
    """A step whose start was refused has no run; its hook gets the input and the code of the refusal."""
    wire: JsonObject = {
        **_REFUSED_START,
        'input': {'city': 'Paris', 'zip_code': '75001'},
        'end_cause': end_cause,
        'outcome': {'kind': 'ERROR', 'code': code, 'message': 'refused'},
    }
    decoded = _dec_parsed(wire, StepEndHookInput[_NestedAddress, int, Never])
    assert isinstance(decoded, StepEndHookInput)
    # SAFETY: the decoded value is the step end hook input with the types that the decoder was given
    step_input = cast('StepEndHookInput[_NestedAddress, int, Never]', decoded)
    assert step_input.input == _NestedAddress(city='Paris', zip_code='75001')
    assert step_input.end_kind is end_kind
    assert isinstance(step_input.end, NotCompleted)
    assert step_input.end.reason.code.value == code


def test_the_hook_input_of_a_refused_start_with_no_input_is_refused() -> None:
    """The core leaves the input out when no row could hold it: also a hook that takes `None` gets the refusal."""
    wire: JsonObject = {
        **_REFUSED_START,
        'end_cause': {'kind': 'STORED_ERROR'},
        'outcome': {'kind': 'ERROR', 'code': 'STEP_INPUT_REFUSED', 'message': 'refused'},
    }
    decoded = decode_parsed(wire, StepEndHookInput[object, int, Never])
    assert decoded == Err(MemberMissing('StepEndHookInput', 'input'))


@pytest.mark.parametrize(
    ('role', 'raw_root', 'expected_root_type'),
    [
        pytest.param('INPUT', TaskRunId(_SAMPLE_UUID).to_text(), TaskRunId, id='task_run_root'),
        pytest.param('OUTPUT', WorkflowRunId(_SAMPLE_UUID).to_text(), WorkflowRunId, id='workflow_run_root'),
        pytest.param('STORED_SCHEDULE_INPUT', f'sc_{_SAMPLE_UUID}', CodecScheduleRoot, id='schedule_root'),
        pytest.param('SIGNAL_PAYLOAD', f'hc_{_SAMPLE_UUID}', CodecHeldCallRoot, id='held_call_root'),
    ],
)
def test_codec_value_codec_bridge_adapter_round_trip_and_erasure(
    role: str, raw_root: str, expected_root_type: type[object]
) -> None:
    """`ValueCodecBridgeAdapter` decodes every core `CodecRoot` text form and propagates erasure (`None`)."""
    seen_roots: list[perennial.CodecRoot] = []

    class _CapturingCodec:
        def encode(self, data: bytes, context: CodecContext) -> bytes:
            seen_roots.append(context.root)
            return data[::-1]

        def decode(self, data: bytes, context: CodecContext) -> bytes | None:
            seen_roots.append(context.root)
            return data[::-1]

    # SAFETY: the bridge adapter takes the codec context as the `dict[str, object]` that the extension passes
    ctx_dict: dict[str, object] = {'role': role, 'root': raw_root}
    adapter = ValueCodecBridgeAdapter(_CapturingCodec())
    wire = adapter.encode(b'{"a":1}', ctx_dict)
    assert wire == b'}1:"a"{'
    assert adapter.decode(wire, ctx_dict) == b'{"a":1}'
    assert len(seen_roots) == 2
    assert all(isinstance(root, expected_root_type) for root in seen_roots)
    # A codec can store the text of the root as a key id, and the three clients share this text.
    assert [root.to_text() for root in seen_roots] == [raw_root, raw_root]

    erasing = ValueCodecBridgeAdapter(_ErasingCodec())
    assert erasing.decode(b'{"a":1}', ctx_dict) is None


class _BrokenCodec:
    """Raises an exception whose text holds a part of the value, as a codec can."""

    def encode(self, data: bytes, context: CodecContext) -> bytes:
        _ = context
        raise KeyError(data.decode())

    def decode(self, data: bytes, context: CodecContext) -> bytes | None:
        _ = context
        raise KeyError(data.decode())


class _CodecOfText:
    """Returns text, as a codec of an app with no type checker can."""

    def encode(self, data: bytes, context: CodecContext) -> bytes:
        _ = context
        # SAFETY: the wrong type of the returned value is what the test needs.
        return cast('bytes', data.decode())

    def decode(self, data: bytes, context: CodecContext) -> bytes | None:
        _ = context
        # SAFETY: the wrong type of the returned value is what the test needs.
        return cast('bytes', data.decode())


@pytest.mark.parametrize('operation', ['encode', 'decode'])
@pytest.mark.parametrize(
    ('codec', 'raised', 'last_line'),
    [
        pytest.param(_BrokenCodec(), KeyError, "KeyError: 'lost'", id='raises'),
        pytest.param(_CodecOfText(), TypeError, 'and it returned str', id='returns_text'),
    ],
)
def test_the_exception_of_a_codec_is_in_the_log_and_goes_on_to_the_bridge(
    codec: ValueCodec, raised: type[Exception], last_line: str, operation: str, caplog: pytest.LogCaptureFixture
) -> None:
    adapter = ValueCodecBridgeAdapter(codec)
    # SAFETY: the bridge adapter takes the codec context as the `dict[str, object]` that the extension passes
    context: dict[str, object] = {'role': 'INPUT', 'root': f'sc_{_SAMPLE_UUID}'}
    call = adapter.encode if operation == 'encode' else adapter.decode
    with pytest.raises(raised):
        call(b'lost', context)
    (record,) = caplog.records
    assert (record.levelname, record.name) == ('ERROR', 'perennial.codec')
    text = record.getMessage()
    assert text.startswith(
        f'the value codec, in its {operation} of the role INPUT for sc_{_SAMPLE_UUID}, raised {raised.__name__}\nTraceback'
    )
    assert text.endswith(last_line)


@pytest.mark.parametrize('raw_root', [str(_SAMPLE_UUID), f'xx_{_SAMPLE_UUID}', ''], ids=['no_kind', 'unknown_kind', 'empty'])
def test_a_codec_root_of_no_known_kind_is_a_defect(raw_root: str) -> None:
    # SAFETY: the bridge adapter takes the codec context as the `dict[str, object]` that the extension passes
    context: dict[str, object] = {'role': 'INPUT', 'root': raw_root}
    with pytest.raises(PerennialDefect, match='names no run, no schedule and no held call'):
        ValueCodecBridgeAdapter(_ErasingCodec()).decode(b'1', context)


@pytest.mark.parametrize(
    ('tp', 'expect_ok'),
    [
        pytest.param(int, True, id='ok_int'),
        pytest.param(str | None, True, id='ok_optional_str'),
        pytest.param(_RichRecord, True, id='ok_rich_dataclass'),
        pytest.param(dict[str, list[int]], True, id='ok_nested_dict_list'),
        pytest.param(tuple[int, str], True, id='ok_fixed_tuple'),
        pytest.param(ScoreAlias, True, id='ok_pep695_alias'),
        pytest.param(BoxAlias[str], True, id='ok_pep695_generic_alias'),
        pytest.param(UserId, True, id='ok_newtype'),
        pytest.param(_GenericBox[int], True, id='ok_generic_dataclass'),
        pytest.param(dict[int, str], False, id='reject_int_dict_key'),
        pytest.param(complex, False, id='reject_complex'),
        pytest.param(memoryview, False, id='reject_memoryview'),
        pytest.param(bytearray, False, id='reject_bytearray'),
        pytest.param(range, False, id='reject_range'),
    ],
)
# SAFETY: the parameter list holds target types of every kind: supported and refused
def test_codec_check_wire_type(tp: object, expect_ok: bool) -> None:
    """`check_wire_type` accepts valid wire types and reports problems for invalid ones."""
    problems = check_wire_type(tp, subject='test_subject')
    if expect_ok:
        assert problems == []
    else:
        assert len(problems) >= 1


def test_a_type_with_no_wire_form_is_one_problem_and_its_arguments_are_not_read() -> None:
    problems = check_wire_type(Callable[[int], int], subject='task t.input')
    assert [subject for subject, _ in problems] == ['task t.input'], problems


def test_codec_check_wire_type_rejects_plain_class() -> None:
    """Plain non-dataclass custom class is rejected by `check_wire_type`."""

    class _Opaque:
        pass

    problems = check_wire_type(_Opaque, subject='opaque')
    assert len(problems) == 1
    assert 'cannot cross the wire' in problems[0][1]


def test_codec_extract_callable_and_signal_reply_types() -> None:
    """`extract_callable_types` extracts input, ok, err, and async flag; `extract_signal_reply_type` extracts reply type."""

    async def _async_task(attempt: AsyncAttempt, inp: _NestedAddress) -> TaskResult[int, _PaymentDeclined]:
        _ = (attempt, inp)
        return Ok(1)

    def _sync_task(attempt: Attempt, inp: str) -> TaskResult[bool]:
        _ = (attempt, inp)
        return Ok(True)

    def _graph_fn(g: GraphBuilder, inp: int) -> GraphEnd[str]:
        _ = (g, inp)
        raise AssertionError('not called')

    in1, ok1, err1, is_async1 = extract_callable_types(_async_task)
    assert in1 is _NestedAddress and ok1 is int and err1 is _PaymentDeclined and is_async1 is True

    in2, ok2, err2, is_async2 = extract_callable_types(_sync_task)
    assert in2 is str and ok2 is bool and is_never_type(err2) and is_async2 is False

    in3, ok3, err3, is_async3 = extract_callable_types(_graph_fn)
    assert in3 is int and ok3 is str and is_never_type(err3) and is_async3 is False

    assert extract_signal_reply_type(_ApproveSignal) is bool
    assert is_never_type(extract_signal_reply_type(_PingSignal))


_ENDED_AT_TEXT = '2026-01-02T03:04:05.000006Z'
_ENDED_AT = datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)


def test_codec_graph_cancelled_outcome_with_deadline_cause_is_deadline_passed() -> None:
    """A graph `cancelled` outcome that carries a `deadline_cause` decodes to `DeadlinePassed` with its instant."""
    tp = NodeOutcome[int, Never]
    outcome = _dec_parsed(
        {
            'kind': 'cancelled',
            'ended_at': _ENDED_AT_TEXT,
            'cancel_cause': None,
            'deadline_cause': DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT.value,
        },
        tp,
        error_map={},
    )
    assert isinstance(outcome, NotCompleted)
    # SAFETY: the decoded cancelled node outcome is `NotCompleted` with a `DeadlinePassed` reason
    outcome_not = cast('NotCompleted[DeadlinePassed[DeadlineCause]]', outcome)
    assert isinstance(outcome_not.reason, DeadlinePassed)
    assert outcome_not.reason.code is DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT
    assert outcome_not.reason.ended_at == _ENDED_AT


def test_codec_graph_err_outcome_carries_ended_at() -> None:
    """A graph `err` outcome that maps to a built-in failure takes its `ended_at` from the core fact."""
    tp = NodeOutcome[int, Never]
    outcome = _dec_parsed(
        {'kind': 'err', 'code': BuiltInCode.TASK_TIMEOUT.value, 'message': 'late', 'data': None, 'ended_at': _ENDED_AT_TEXT},
        tp,
        error_map={},
    )
    assert isinstance(outcome, NotCompleted)
    # SAFETY: the decoded err node outcome is `NotCompleted` with a `BuiltInFailure` reason
    outcome_not = cast('NotCompleted[BuiltInFailure[BuiltInCode]]', outcome)
    assert isinstance(outcome_not.reason, BuiltInFailure)
    assert outcome_not.reason.code is BuiltInCode.TASK_TIMEOUT
    assert outcome_not.reason.detail == 'late'
    assert outcome_not.reason.ended_at == _ENDED_AT


@pytest.mark.parametrize(
    'raw',
    [
        pytest.param({'kind': 'cancelled', 'cancel_cause': 'CANCELLED_BY_OPERATOR'}, id='cancelled_without_ended_at'),
        pytest.param({'kind': 'cancelled', 'ended_at': _ENDED_AT_TEXT}, id='cancelled_without_any_cause'),
        pytest.param(
            {'kind': 'err', 'code': BuiltInCode.TASK_TIMEOUT.value, 'message': None, 'data': None, 'ended_at': None},
            id='err_without_ended_at',
        ),
        pytest.param({'kind': 'kept_running', 'node_id': 'c', 'step_seq': 3}, id='released_without_child_and_instant'),
    ],
)
# SAFETY: the parameter is a parsed wire outcome: a JSON object with values of different types
def test_codec_graph_outcome_missing_core_fact_is_a_defect(raw: dict[str, object]) -> None:
    """A graph node outcome without a fact that its type needs raises a `PerennialDefect` that names the missing fact."""
    with pytest.raises(PerennialDefect, match='core fact missing'):
        _dec_parsed(raw, NodeOutcome[int, Never], error_map={})


def test_codec_declared_error_needs_no_ended_at() -> None:
    """A declared error carries no instant, so a missing `ended_at` is not a defect for it."""
    err_map = extract_error_classes(_PaymentDeclined)
    code, _msg, data = _payload(_PaymentDeclined(reason='x', retryable=False))
    assert _outcome(code, None, data, err_map) == _PaymentDeclined(reason='x', retryable=False)


def test_codec_built_in_failure_without_ended_at_is_a_defect() -> None:
    """A built-in failure carries an instant, so a missing `ended_at` raises a `PerennialDefect`."""
    with pytest.raises(PerennialDefect, match='core fact missing'):
        _outcome(BuiltInCode.TASK_TIMEOUT.value, 'late', None, {})


@pytest.mark.parametrize('hook', ['run', 'step'])
def test_codec_hook_input_without_ended_at_is_a_defect(hook: str) -> None:
    """A run end or step end hook input without `ended_at` raises a `PerennialDefect` that names the missing fact."""
    run_id = str(uuid.uuid4())
    if hook == 'run':
        # SAFETY: the value is a parsed wire hook input: a JSON object with values of different types
        raw: dict[str, object] = {
            'run_id': run_id,
            'workflow_name': 'wf',
            'workflow_version': 1,
            'form': 'DURABLE_FUNCTION',
            'end_kind': 'CANCELLED',
            'input': 1,
            'end_cause': {'kind': 'CANCEL', 'code': 'CANCELLED_BY_OPERATOR'},
            'outcome': {'kind': 'NONE'},
        }
        tp: object = RunEndHookInput[int, int, Never]
    else:
        raw = {
            'run_id': run_id,
            'step_seq': 1,
            'step_state': 'CANCELLED',
            'input': 1,
            'end_cause': {'kind': 'CANCEL', 'code': 'CANCELLED_BY_OPERATOR'},
            'outcome': {'kind': 'NONE'},
        }
        tp = StepEndHookInput[int, int, Never]
    with pytest.raises(PerennialDefect, match='core fact missing'):
        _dec_parsed(raw, tp, error_map={})


def test_a_node_that_has_not_ended_decodes_as_node_not_ended_and_names_the_node() -> None:
    """The core writes `{"kind": "not_ended", "node_id": ...}` for a member that an any-of join left unended."""
    tp = perennial.sets.NodeOutcome[int, Never]
    decoded = _dec_parsed({'kind': 'not_ended', 'node_id': 'slow'}, tp)
    assert decoded == perennial.NodeNotEnded(node='slow')
    assert _dec_parsed({'kind': 'ok', 'value': 3}, tp) == Completed(3)


@dataclass(frozen=True)
class _ErrMessage:
    kind: Literal['err']
    reason: str


@dataclass(frozen=True)
class _ErrCodeMessage:
    kind: Literal['err']
    code: str


@dataclass(frozen=True)
class _KeptRunningMessage:
    kind: Literal['kept_running']
    sku: str


@dataclass(frozen=True)
class _CancelledMessage:
    kind: Literal['cancelled']
    deadline_cause: str


@dataclass(frozen=True)
class _OkMessage:
    kind: Literal['ok']
    value: str


@pytest.mark.parametrize(
    'message',
    [
        _ErrMessage(kind='err', reason='late'),
        _ErrCodeMessage(kind='err', code='E1'),
        _KeptRunningMessage(kind='kept_running', sku='s'),
        _CancelledMessage(kind='cancelled', deadline_cause='x'),
        _OkMessage(kind='ok', value='v'),
    ],
    ids=['err', 'err_with_a_code', 'released', 'cancelled', 'ok'],
)
def test_a_union_of_the_author_with_the_kind_of_a_node_outcome_decodes_as_the_union(
    message: _ErrMessage | _ErrCodeMessage | _KeptRunningMessage | _CancelledMessage | _OkMessage,
) -> None:
    tp = type(message) | int
    assert decode_bytes(_enc(message), tp) == Ok(message)


def test_a_node_outcome_with_an_error_code_that_no_member_declares_is_refused() -> None:
    result = decode_parsed({'kind': 'err', 'code': 'OF_AN_EARLIER_BUILD', 'data': {}}, perennial.sets.NodeOutcome[int, _PaymentDeclined])
    assert isinstance(result, Err), result
    assert 'OF_AN_EARLIER_BUILD' in result.error.message, result


@pytest.mark.parametrize(
    ('step_state', 'end_cause', 'expected'),
    [
        ('FAILED', {'kind': 'CANCEL', 'code': 'CANCELLED_BY_OPERATOR'}, StepEndKind.CANCELLED),
        ('CANCELLED', {'kind': 'CANCEL', 'code': 'STOPPED_BY_WORKFLOW_CODE'}, StepEndKind.CANCELLED),
        ('FAILED', {'kind': 'DEADLINE', 'code': 'WORKFLOW_RUN_DEADLINE_PASSED'}, StepEndKind.DEADLINE_PASSED),
    ],
    ids=['cancelled_child', 'stopped_step', 'child_past_its_deadline'],
)
def test_the_end_kind_of_a_step_hook_agrees_with_its_end(
    step_state: str, end_cause: Mapping[str, str], expected: StepEndKind
) -> None:
    decoded = _dec_parsed(
        {
            'run_id': str(_SAMPLE_UUID),
            'step_seq': 1,
            'step_state': step_state,
            'input': 1,
            'end_cause': end_cause,
            'outcome': {'kind': 'ERROR', 'code': end_cause['code']},
            'ended_at': _SAMPLE_DT_UTC.isoformat(),
        },
        StepEndHookInput[int, int, Never],
        error_map={},
    )
    assert isinstance(decoded, StepEndHookInput)
    # SAFETY: the decoded value is the step end hook input with the types that the decoder was given
    step_input = cast('StepEndHookInput[int, int, Never]', decoded)
    assert step_input.end_kind is expected
    assert isinstance(step_input.end, NotCompleted), step_input.end
    assert step_input.end.reason.code.value == end_cause['code']


@pytest.mark.parametrize(
    'ended_at',
    [
        datetime(2026, 12, 15, 12, 0, 0, 1, tzinfo=timezone.utc),
        datetime(2041, 3, 28, 8, 29, 32, 217_497, tzinfo=timezone.utc),
        datetime(1974, 5, 25, 20, 11, 53, 873_224, tzinfo=timezone.utc),
    ],
    ids=['near', 'late', 'early'],
)
def test_a_returned_failed_outcome_keeps_the_microseconds_of_its_end(ended_at: datetime) -> None:
    data = encode_failed_outcome_error_data(cancelled_end(CancelCause.CANCELLED_BY_OPERATOR, ended_at))
    assert isinstance(data, bytes), data
    micros = json.loads(data)['ended_at_micros']
    assert datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros) == ended_at


def test_a_not_ended_node_with_no_node_name_is_refused_as_a_missing_member() -> None:
    result = decode_parsed({'kind': 'not_ended'}, perennial.sets.NodeOutcome[int, Never])
    assert isinstance(result, Err) and isinstance(result.error, MemberMissing), result


def _returned_envelope(payload: Mapping[str, object]) -> bytes:  # SAFETY: the payload is the stored JSON object of a returned failed outcome: text keys, values that are text, numbers, `None` or nested objects
    return json.dumps(payload).encode()


def test_codec_refuses_a_deep_nested_returned_cause_through_the_catalog_failure() -> None:
    cause = {
        'v': 1,
        'kind': 'DECLARED_ERROR',
        'code': 'WHY',
        'message': None,
        'data_text': '{}',
        'ended_at_micros': None,
        'cause': None,
    }
    for _ in range(400):
        cause = {
            'v': 1,
            'kind': 'FAILED_OUTCOME',
            'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
            'message': 'nested',
            'data_text': None,
            'ended_at_micros': None,
            'cause': cause,
        }
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        _returned_envelope(cause),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def test_codec_refuses_an_out_of_range_returned_end_time() -> None:
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'code': BuiltInCode.UNHANDLED_EXCEPTION.value,
        'message': 'boom',
        'data_text': None,
        'ended_at_micros': 10**18,
        'cause': None,
    }
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        _returned_envelope(envelope),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def test_codec_refuses_an_unknown_reason_code_in_a_returned_outcome() -> None:
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'code': 'NOT_A_REAL_CODE',
        'message': 'x',
        'data_text': None,
        'ended_at_micros': None,
        'cause': None,
    }
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        _returned_envelope(envelope),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def test_codec_refuses_a_declared_error_cause_with_no_data_text() -> None:
    envelope = {
        'v': 1,
        'kind': 'DECLARED_ERROR',
        'code': 'WHY',
        'message': None,
        'data_text': None,
        'ended_at_micros': None,
        'cause': None,
    }
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        _returned_envelope(envelope),
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def test_parse_json_bytes_refuses_a_text_nested_beyond_the_interpreter_limit() -> None:
    result = parse_json_bytes(b'[' * 200_000 + b']' * 200_000)
    assert isinstance(result, Err), result


def test_codec_refuses_a_returned_cause_text_nested_beyond_the_interpreter_limit() -> None:
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        b'[' * 200_000 + b']' * 200_000,
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def test_codec_refuses_to_encode_a_returned_cause_nested_beyond_the_stored_json_bound() -> None:
    cause: perennial.sets.ReturnedOutcome = perennial.FailedOutcome(code=BuiltInCode.UNHANDLED_EXCEPTION, detail='innermost')
    for _ in range(MAX_STORED_JSON_DEPTH + 100):
        cause = perennial.FailedOutcomeWithCause(detail='nested', cause=cause)
    returned = NotCompleted(
        reason=perennial.FailedOutcomeReturned(
            cause=cause,
            ended_at=_ENDED_AT,
            subject=perennial.ReasonSubject(call=perennial.CallName.WAIT, target=None),
            detail=None,
        )
    )
    with pytest.raises(PerennialDefect, match='nests deeper than'):
        encode_failed_outcome_error_data(returned)


def test_codec_refuses_to_encode_a_declared_error_cause_with_no_encoded_data(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Plain(perennial.Error, code='PLAIN_ONE'):
        pass

    # SAFETY: the monkeypatch replaces the payload extractor; the test passes any error object
    def _plain_payload(_err: object) -> Ok[tuple[str, str | None, bytes | None]]:
        return Ok(('PLAIN_ONE', None, None))

    monkeypatch.setattr(codec_module, 'extract_declared_error_payload', _plain_payload)
    with pytest.raises(PerennialDefect, match='no encoded data'):
        encode_failed_outcome_error_data(_Plain())


def test_codec_refuses_a_missing_returned_cause_data_as_a_decode_failure() -> None:
    result = decode_error_outcome(
        BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'outer',
        None,
        {},
        ended_at=datetime(2026, 1, 2, tzinfo=timezone.utc),
    )
    assert isinstance(result, Err), result


def _is_not_completed(value: object) -> TypeGuard[NotCompleted[Any]]:
    return isinstance(value, NotCompleted)


def test_codec_graph_node_outcome_values_round_trip_through_the_core_wire_form() -> None:
    from perennial import ChildStepKeptRunning, EndJoinNotMet, FailedOutcomeReturned, NodeNotEnded, ReasonSubject

    ended = datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)
    child_id = WorkflowRunId(uuid.UUID(int=0x5EED))
    subject = ReasonSubject(call=perennial.CallName.WAIT, target=None)
    err_map = extract_error_classes(_PaymentDeclined)
    tp = NodeOutcome[int, _PaymentDeclined] | NotCompleted[EndJoinNotMet] | NotCompleted[ChildStepKeptRunning]

    encoded_ok = encode_value(Completed(7))
    assert isinstance(encoded_ok, Ok), encoded_ok
    assert json.loads(encoded_ok.value.decode('utf-8')) == {'kind': 'ok', 'value': 7}
    decoded_ok = decode_bytes(encoded_ok.value, tp, error_map=err_map)
    assert decoded_ok == Ok(Completed(7)), decoded_ok

    encoded_not_ended = encode_value(NodeNotEnded(node='slow'))
    assert isinstance(encoded_not_ended, Ok), encoded_not_ended
    assert json.loads(encoded_not_ended.value.decode('utf-8')) == {'kind': 'not_ended', 'node_id': 'slow'}
    decoded_not_ended = decode_bytes(encoded_not_ended.value, tp, error_map=err_map)
    assert decoded_not_ended == Ok(NodeNotEnded(node='slow')), decoded_not_ended

    samples: tuple[tuple[str, object], ...] = (
        ('skipped', NotCompleted(NodeSkipped(node='n1', subject=subject, detail='skipped'))),
        ('cancelled', NotCompleted(Cancelled(code=CancelCause.CANCELLED_BY_OPERATOR, ended_at=ended, subject=subject, detail='op'))),
        ('deadline', NotCompleted(DeadlinePassed(code=DeadlineCause.DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE, ended_at=ended, subject=subject, detail='dl'))),
        ('kept_running', NotCompleted(ChildStepKeptRunning(child=child_id, parent_ended_at=ended, subject=subject, detail='rel'))),
        ('system', NotCompleted(BuiltInFailure(code=BuiltInCode.UNHANDLED_EXCEPTION, ended_at=ended, subject=subject, detail='boom'))),
        ('end_join', NotCompleted(EndJoinNotMet(not_completed=('a',), total=1, ended_at=ended, subject=subject, detail='unmet'))),
        (
            'returned',
            NotCompleted(
                FailedOutcomeReturned(
                    cause=perennial.FailedOutcome(code=BuiltInCode.UNHANDLED_EXCEPTION, detail='inner'),
                    ended_at=ended,
                    subject=subject,
                    detail='outer',
                )
            ),
        ),
    )
    for label, sample in samples:
        encoded = encode_value(sample)
        assert isinstance(encoded, Ok), (label, encoded)
        decoded = decode_bytes(encoded.value, tp, error_map=err_map)
        assert isinstance(decoded, Ok), (label, decoded)
        assert _is_not_completed(decoded.value), (label, decoded.value)
        assert _is_not_completed(sample), (label, sample)
        assert type(decoded.value.reason) is type(sample.reason), label

    wrong_inner = encode_value(Completed('not-an-int'))
    assert isinstance(wrong_inner, Ok), wrong_inner
    assert isinstance(decode_bytes(wrong_inner.value, tp, error_map=err_map), Err)

    wrong_standalone = encode_value(Completed('not-an-int'))
    assert isinstance(wrong_standalone, Ok), wrong_standalone
    assert isinstance(decode_bytes(wrong_standalone.value, Completed[int]), Err)
    assert decode_bytes(encoded_ok.value, Completed[int]) == Ok(Completed(7))


def test_an_error_whose_data_the_core_dropped_does_not_read_with_the_defaults_of_its_class() -> None:
    class _Throttled(perennial.Error, code='CODEC_THROTTLED'):
        wait_seconds: int = 30
        note: str = ''

    class _Closed(perennial.Error, code='CODEC_CLOSED'):
        """An error with no fields: it has no data that can be too large."""

    dropped = decode_error_outcome('CODEC_THROTTLED', None, None, {'CODEC_THROTTLED': _Throttled})
    assert isinstance(dropped, Err), dropped
    assert 'the data of the error CODEC_THROTTLED is not stored' in dropped.error.message
    assert decode_error_outcome('CODEC_CLOSED', None, None, {'CODEC_CLOSED': _Closed}) == Ok(_Closed())


@pytest.mark.parametrize(
    'stored',
    [
        pytest.param(None, id='no detail'),
        pytest.param([], id='no object'),
        pytest.param({'total_not_completed': 3}, id='no list of node ids'),
        pytest.param({'not_completed_node_ids': ['n2']}, id='no count'),
        pytest.param({'not_completed_node_ids': ['n2'], 'total_not_completed': '3'}, id='a count that is a text'),
    ],
)
# SAFETY: each case is a JSON value that is not the detail that the core stores
def test_an_unmet_end_join_whose_stored_detail_does_not_read_is_refused_and_no_count_is_made_up(stored: object) -> None:
    data = None if stored is None else _enc(stored)
    ended_at = datetime(2026, 1, 2, tzinfo=timezone.utc)
    refused = decode_error_outcome(WorkflowFailureCause.END_JOIN_NOT_MET.value, None, data, {}, ended_at=ended_at)
    assert isinstance(refused, Err) and isinstance(refused.error, ValueRefused), refused
    assert 'not_completed_node_ids' in refused.error.message and 'total_not_completed' in refused.error.message
