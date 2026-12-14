"""Unit tests for the strict JSON wire codec, declared errors, hooks, and ValueCodec adapter."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Annotated, Literal, Never, TypedDict

import pytest

import horsies
from horsies.core.codec import (
    CodecError,
    ValueCodecBridgeAdapter,
    check_wire_type,
    decode_bytes,
    decode_error_outcome,
    encode_value,
    extract_declared_error_payload,
    extract_error_classes,
)


class _Color(Enum):
    RED = 'red'
    BLUE = 'blue'


class _LineItem(TypedDict):
    sku: str
    qty: int


@dataclass(frozen=True)
class _Payload:
    tag: Literal['v1']
    uid: uuid.UUID
    when: datetime
    day: date
    at: time
    amount: Decimal
    span: timedelta
    raw: bytes
    color: _Color
    items: tuple[_LineItem, ...]
    tags: frozenset[str]
    meta: dict[str, int]
    note: str | None


@horsies.error('PAYMENT_DECLINED')
@dataclass(frozen=True)
class _PaymentDeclined:
    reason: str
    retryable: bool = False


class _ReverseCodec(horsies.ValueCodec):
    def encode(self, value: bytes, context: horsies.CodecContext) -> bytes:
        assert context.role in set(horsies.CodecRole)
        return value[::-1]

    def decode(self, value: bytes, context: horsies.CodecContext) -> bytes:
        assert context.role in set(horsies.CodecRole)
        return value[::-1]


def test_codec_primitives_and_containers() -> None:
    """Every supported Python scalar, container, dataclass, TypedDict, Enum, and ID round-trips cleanly."""
    sample = _Payload(
        tag='v1',
        uid=uuid.uuid4(),
        when=datetime(2026, 6, 15, 12, 30, 45, 123456, tzinfo=timezone.utc),
        day=date(2026, 6, 15),
        at=time(12, 30, 45),
        amount=Decimal('49.95'),
        span=timedelta(seconds=90, microseconds=500),
        raw=b'\x00\x01hello\xff',
        color=_Color.BLUE,
        items=({'sku': 'A1', 'qty': 2},),
        tags=frozenset({'fast', 'vip'}),
        meta={'attempts': 3},
        note=None,
    )
    encoded = encode_value(sample)
    decoded = decode_bytes(encoded, _Payload)
    assert decoded == sample

    # Annotated and Union round-trip.
    ann_tp = Annotated[int | str, 'doc']
    assert decode_bytes(encode_value(42), ann_tp) == 42
    assert decode_bytes(encode_value('ok'), ann_tp) == 'ok'

    # Run IDs round-trip.
    tid = horsies.TaskRunId._from_uuid(uuid.uuid4())  # pyright: ignore[reportPrivateUsage]
    wid = horsies.WorkflowRunId._from_uuid(uuid.uuid4())  # pyright: ignore[reportPrivateUsage]
    assert decode_bytes(encode_value(tid), horsies.TaskRunId) == tid
    assert decode_bytes(encode_value(wid), horsies.WorkflowRunId) == wid


def test_codec_strict_rejections_and_depth() -> None:
    """Non-finite floats, naive datetimes, non-str dict keys, bad JSON, and excessive nesting fail."""
    with pytest.raises(CodecError):
        encode_value(float('nan'))
    with pytest.raises(CodecError):
        encode_value(float('inf'))
    with pytest.raises(CodecError):
        encode_value(datetime(2026, 1, 1, 0, 0, 0))  # naive
    with pytest.raises(CodecError):
        encode_value({1: 'bad'})  # non-str key
    with pytest.raises(CodecError):
        decode_bytes(b'{not json', dict[str, str])
    with pytest.raises(CodecError):
        decode_bytes(encode_value(True), int)

    nested: object = 1
    for _ in range(320):
        nested = [nested]
    with pytest.raises(CodecError):
        encode_value(nested)


def test_codec_declared_errors_and_hooks() -> None:
    """Declared `@horsies.error` payloads, built-in failures, and custom ValueCodec adapter round-trip."""
    err_map = extract_error_classes(_PaymentDeclined | Never)
    assert err_map == {'PAYMENT_DECLINED': _PaymentDeclined}

    err = _PaymentDeclined(reason='insufficient_funds', retryable=False)
    code, _msg, data = extract_declared_error_payload(err)
    assert code == 'PAYMENT_DECLINED'
    assert data is not None
    restored = decode_error_outcome(code, None, data, err_map)
    assert restored == err

    # Built-in codes decode to SystemFailure / Cancelled / DeadlinePassed / EndJoinNotMet.
    sys_fail = decode_error_outcome(horsies.BuiltInCode.TASK_TIMEOUT.value, 'timed out', None, {})
    assert isinstance(sys_fail, horsies.SystemFailure)
    assert sys_fail.code is horsies.BuiltInCode.TASK_TIMEOUT

    cancelled = decode_error_outcome(horsies.CancelCause.CANCELLED_BY_OPERATOR.value, None, None, {})
    assert isinstance(cancelled, horsies.Cancelled)

    expired = decode_error_outcome(horsies.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT.value, None, None, {})
    assert isinstance(expired, horsies.DeadlinePassed)

    ejnm = decode_error_outcome(
        horsies.WorkflowFailureCause.END_JOIN_NOT_MET.value,
        None,
        encode_value({'not_completed': ['n2'], 'total': 3}),
        {},
    )
    assert isinstance(ejnm, horsies.EndJoinNotMet)
    assert ejnm.not_completed == ('n2',)
    assert ejnm.total == 3

    # Custom ValueCodecBridgeAdapter.
    adapter = ValueCodecBridgeAdapter(_ReverseCodec())
    ctx = {'role': 'INPUT', 'root_kind': 'TASK_RUN', 'root': str(uuid.uuid4()), 'name': 't', 'version': None}
    wire = adapter.encode(b'{"a":1}', ctx)
    assert wire == b'}1:"a"{'
    assert adapter.decode(wire, ctx) == b'{"a":1}'


def test_codec_wire_type_checker() -> None:
    """`check_wire_type` accepts wire-safe types and rejects non-str dict keys and plain classes."""

    class _Opaque:
        pass

    assert check_wire_type(_Payload, subject='payload') == []
    assert check_wire_type(dict[str, list[int]], subject='ok') == []

    bad_key = check_wire_type(dict[int, str], subject='bad_dict')
    assert len(bad_key) == 1
    assert 'str' in bad_key[0][1]

    bad_cls = check_wire_type(_Opaque, subject='opaque')
    assert len(bad_cls) == 1
    assert 'cannot cross the wire' in bad_cls[0][1]
