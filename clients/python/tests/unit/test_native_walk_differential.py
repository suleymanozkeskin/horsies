"""Differential, behavioral, re-entrancy, time-slicing, and early-stop tests for the native Rust codec walk."""

from __future__ import annotations

import enum
import importlib.util
import json
import math
import sys
import time as time_mod
import types
import uuid
from collections.abc import Callable, ItemsView, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal, NotRequired, Protocol, Required, TypedDict, cast

import pydantic

import perennial._core as _core
from perennial._catalog.defaults import MAX_VALUE_JSON_DEPTH
from perennial import (
    Completed,
    EncodedValue,
    Err,
    Ok,
    QuarantineId,
    TaskRunId,
    ChildProcessIncidentId,
    WorkerId,
    WorkflowRunId,
)
from perennial.core import codec as _codec
from perennial.core.codec import decode_bytes, decode_parsed, encode_value
from perennial.core.codec_failures import (
    AboveStoredMaximum,
    BytesNotJson,
    CoreRefusedValue,
    DecodeFailure,
    EncodeFailure,
    MemberNotInType,
    NestingTooDeep,
    NumberNotFinite,
    ReadsBackAsAnother,
    TextNotUtf8,
    ValueRefused,
)
from perennial.core.codec_plan import plan_of
from perennial.core.declared_members import encode_as_declared


# --- Reference pure-Python oracle (mirrors pre-native behavior) ---


# SAFETY: `value` is any test value passed into the reference codec oracle.
def _ref_encode_value(value: object) -> Ok[bytes] | Err[EncodeFailure]:
    if isinstance(value, EncodedValue):
        return Ok(value.text.encode('utf-8'))
    native = _codec.to_json_native(value, depth=0)
    if isinstance(native, Err):
        return native
    try:
        return Ok(_core.encode_user_value(native.value))
    except (TypeError, ValueError) as err:
        support = _codec.codec_plan_support()
        return Err(CoreRefusedValue(str(err), path=support.place_of_non_utf8(value)))


# SAFETY: `target_type` is a Python type expression under test in the reference codec oracle.
def _ref_decode_bytes(raw: bytes, target_type: object) -> Ok[object] | Err[DecodeFailure]:
    unwrapped = _codec.unwrap_type(target_type)
    if unwrapped is EncodedValue:
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError as err:
            return Err(TextNotUtf8(err.start))
        return Ok(EncodedValue(text=text, size_bytes=len(raw)))
    try:
        parsed: object = json.loads(raw.decode('utf-8'))
    except UnicodeDecodeError as err:
        return Err(BytesNotJson(f'byte {err.start} does not start a valid UTF-8 sequence'))
    except (ValueError, RecursionError) as err:
        return Err(BytesNotJson(str(err)))
    try:
        decoded = _codec.codec_plan_support().reader_of(unwrapped)(parsed, None)
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    return decoded


# SAFETY: `value` is any test value and `declared` is a Python type expression under test.
def _ref_encode_as_declared(value: object, declared: object) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure]:
    encoded = _ref_encode_value(value)
    if isinstance(encoded, Err):
        return Err(encoded.error)
    decoded = _ref_decode_bytes(encoded.value, declared)
    return Err(decoded.error) if isinstance(decoded, Err) else encoded


# --- Test domain types ---


class Color(enum.StrEnum):
    RED = 'red'
    GREEN = 'green'
    BLUE = 'blue'


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 2


class PlainEnum(enum.Enum):
    A = 'alpha'
    B = 42


class CustomMissingEnum(enum.Enum):
    YES = 'yes'
    NO = 'no'

    @classmethod
    # SAFETY: `enum.Enum._missing_` takes an arbitrary lookup value from Python's enum machinery.
    def _missing_(cls, value: object) -> CustomMissingEnum | None:
        if isinstance(value, str) and value.lower() == 'y':
            return cls.YES
        return None


class Perms(enum.Flag):
    READ = 1
    WRITE = 2


@dataclass(frozen=True, slots=True)
class SlottedPoint:
    x: int
    y: float
    label: str | None = None


@dataclass
class DictPoint:
    x: int
    y: int
    tags: list[str] = field(default_factory=lambda: [])


@dataclass(frozen=True)
class KwOnlyItem:
    id: int
    name: str
    active: bool = True
    computed: int = field(init=False, default=99)


@dataclass(frozen=True, slots=True)
class ValidatedPositive:
    n: int

    def __post_init__(self) -> None:
        if self.n <= 0:
            raise ValueError('n must be positive')


@dataclass(frozen=True, slots=True)
class GenericBox[T]:
    item: T
    note: str


@dataclass(frozen=True, slots=True)
class TreeNode:
    name: str
    children: list[TreeNode]


class TotalTD(TypedDict):
    a: int
    b: str


class PartialTD(TypedDict, total=False):
    req: Required[int]
    opt: NotRequired[str]


class PlainPydantic(pydantic.BaseModel):
    id: int
    name: str
    score: float = 1.5


class ConstrainedPydantic(pydantic.BaseModel):
    count: int = pydantic.Field(gt=0)
    tag: str

    @pydantic.field_validator('tag')
    @classmethod
    def _non_empty(cls, v: str) -> str:
        if not v:
            raise ValueError('tag cannot be empty')
        return v


class AliasedPydantic(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(populate_by_name=True)
    user_id: int = pydantic.Field(validation_alias=pydantic.AliasChoices('uid', 'user_id'))
    name: str


class ExtraAllowPydantic(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra='allow')
    id: int


class RootListModel(pydantic.RootModel[list[int]]):
    pass


@dataclass(frozen=True, slots=True)
class CardPay:
    kind: Literal['card']
    last4: str


@dataclass(frozen=True, slots=True)
class WirePay:
    kind: Literal['wire']
    iban: str


type PaymentUnion = CardPay | WirePay


@dataclass(frozen=True, slots=True)
class BigEnvelope:
    uid: uuid.UUID
    when: datetime
    day: date
    tod: time
    span: timedelta
    price: Decimal
    blob: bytes
    color: Color
    level: Level
    plain: PlainEnum
    point: SlottedPoint
    dpoint: DictPoint
    td: TotalTD
    ptd: PartialTD
    pm: PlainPydantic
    pay: PaymentUnion
    pair: tuple[int, str]
    nums: tuple[int, ...]
    empty_t: tuple[()]
    bag: set[str]
    fbag: frozenset[int]
    lookup: dict[Color, list[int]]
    maybe: int | None
    union_scalar: int | str | float
    box: GenericBox[Decimal]
    tree: TreeNode


def _assert_same_encode_result(
    got: Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother],
    ref: Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother],
    context: str,
) -> None:
    if isinstance(ref, Ok):
        assert isinstance(got, Ok), f'{context}: native failed with {got!r} while reference succeeded'
        assert got.value == ref.value, f'{context}: bytes differ: {got.value!r} != {ref.value!r}'
    else:
        assert isinstance(got, Err), f'{context}: native succeeded with {got!r} while reference failed with {ref.error!r}'
        assert type(got.error) is type(ref.error), (
            f'{context}: failure class mismatch: {type(got.error).__name__} ({got.error!r}) '
            f'!= {type(ref.error).__name__} ({ref.error!r})'
        )
        got_path = getattr(got.error, 'path', '')
        ref_path = getattr(ref.error, 'path', '')
        assert got_path == ref_path, f'{context}: failure path mismatch: {got_path!r} != {ref_path!r}'


def _assert_same_decode_result(
    got: Ok[object] | Err[DecodeFailure],
    ref: Ok[object] | Err[DecodeFailure],
    context: str,
) -> None:
    if isinstance(ref, Ok):
        assert isinstance(got, Ok), f'{context}: native failed with {got!r} while reference succeeded'
        if isinstance(ref.value, float) and isinstance(got.value, float):
            assert got.value == ref.value
            assert math.copysign(1.0, got.value) == math.copysign(1.0, ref.value)
        else:
            assert got.value == ref.value, f'{context}: decoded mismatch: {got.value!r} != {ref.value!r}'
            assert type(got.value) is type(ref.value), f'{context}: type mismatch: {type(got.value)} != {type(ref.value)}'
    else:
        assert isinstance(got, Err), f'{context}: native succeeded with {got!r} while reference failed with {ref.error!r}'
        assert type(got.error) is type(ref.error), (
            f'{context}: failure class mismatch: {type(got.error).__name__} ({got.error!r}) '
            f'!= {type(ref.error).__name__} ({ref.error!r})'
        )
        got_path = getattr(got.error, 'path', '')
        ref_path = getattr(ref.error, 'path', '')
        assert got_path == ref_path, f'{context}: failure path mismatch: {got_path!r} != {ref_path!r}'


def test_differential_all_valid_types_and_roundtrips() -> None:
    sample_uuid = uuid.UUID('12345678-1234-4567-89ab-123456789abc')
    tz_plus3 = timezone(timedelta(hours=3))
    env = BigEnvelope(
        uid=sample_uuid,
        when=datetime(2026, 6, 15, 14, 30, 5, 123456, tzinfo=tz_plus3),
        day=date(2026, 6, 15),
        tod=time(9, 45, 12, 500),
        span=timedelta(days=-2, seconds=3661, microseconds=42),
        price=Decimal('199.950'),
        blob=b'\x00\x01\x02hello\xff',
        color=Color.BLUE,
        level=Level.HIGH,
        plain=PlainEnum.B,
        point=SlottedPoint(x=-42, y=-0.0, label='İstanbul "🚀"\n\t\\'),
        dpoint=DictPoint(x=1, y=2, tags=['a', 'b']),
        td={'a': 7, 'b': 'ok'},
        ptd={'req': 10},
        pm=PlainPydantic(id=3, name='alice', score=2.25),
        pay=CardPay(kind='card', last4='4242'),
        pair=(1, 'two'),
        nums=(10, 20, 30),
        empty_t=(),
        bag={'zeta', 'alpha', 'mu'},
        fbag=frozenset({3, 1, 2}),
        lookup={Color.RED: [1, 2], Color.GREEN: []},
        maybe=None,
        union_scalar=1.25,
        box=GenericBox(item=Decimal('-0.0001'), note='boxed'),
        tree=TreeNode('root', [TreeNode('a', []), TreeNode('b', [TreeNode('c', [])])]),
    )

    cases: list[tuple[str, object, object]] = [
        ('none', None, None),
        ('bool_true', True, bool),
        ('bool_false', False, bool),
        ('int_zero', 0, int),
        ('int_i64_min', -(1 << 63), int),
        ('int_i64_max', (1 << 63) - 1, int),
        ('int_u64_max', (1 << 64) - 1, int),
        ('int_huge', 10**80 + 7, int),
        ('int_neg_huge', -(10**80 + 7), int),
        ('float_neg_zero', -0.0, float),
        ('float_pos_zero', 0.0, float),
        ('float_subnormal', 5e-324, float),
        ('float_small_exp', 1e-5, float),
        ('float_small_fixed', 1e-4, float),
        ('float_large_fixed', 1e15, float),
        ('float_large_exp', 1e16, float),
        ('float_max', sys.float_info.max, float),
        ('float_from_int', 5, float),
        ('str_ascii_escapes', 'a"b\\c\x00\x08\x0c\n\r\t\x1f', str),
        ('str_unicode', 'İbrahim 山田 🚀', str),
        ('bytes_empty', b'', bytes),
        ('bytes_1', b'a', bytes),
        ('bytes_2', b'ab', bytes),
        ('bytes_3', b'abc', bytes),
        ('bytes_bin', bytes(range(256)), bytes),
        ('uuid', sample_uuid, uuid.UUID),
        ('datetime_utc', datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc), datetime),
        ('datetime_offset', datetime(2026, 12, 31, 23, 59, 59, 999999, tzinfo=tz_plus3), datetime),
        ('date', date(2026, 2, 28), date),
        ('time', time(23, 59, 59, 123456), time),
        ('timedelta', timedelta(days=3, microseconds=7), timedelta),
        ('decimal', Decimal('1234567890.000123'), Decimal),
        ('decimal_neg_zero', Decimal('-0.0'), Decimal),
        ('encoded_value_root', EncodedValue('{"b": 2, "a": 1}', 16), EncodedValue),
        ('encoded_value_in_list', [EncodedValue('{"a": 1}', 8)], list[EncodedValue]),
        ('enum_str', Color.RED, Color),
        ('enum_int', Level.LOW, Level),
        ('enum_plain', PlainEnum.A, PlainEnum),
        ('enum_missing', CustomMissingEnum.YES, CustomMissingEnum),
        ('enum_flag', Perms.READ | Perms.WRITE, Perms),
        ('literal_str', 'go', Literal['go', 'stop']),
        ('literal_mixed', 1, Literal[True, 1, 'x', None]),
        ('literal_enum', Color.GREEN, Literal[Color.RED, Color.GREEN]),
        ('literal_bytes', b'hi', Literal[b'hi', b'lo']),
        ('kwonly_dc', KwOnlyItem(id=1, name='k'), KwOnlyItem),
        ('validated_dc', ValidatedPositive(n=5), ValidatedPositive),
        ('constrained_pm', ConstrainedPydantic(count=3, tag='ok'), ConstrainedPydantic),
        ('aliased_pm', AliasedPydantic(user_id=7, name='bob'), AliasedPydantic),
        ('root_model', RootListModel([1, 2, 3]), RootListModel),
        ('completed', Completed(42), Completed[int]),
        ('optional_some', 'hi', str | None),
        ('optional_none', None, str | None),
        ('union_wire_pay', WirePay(kind='wire', iban='DE89'), PaymentUnion),
        ('cross_rep_dict_to_dc', {'x': 1, 'y': 2.5}, SlottedPoint),
        ('cross_rep_str_to_uuid', str(sample_uuid), uuid.UUID),
        ('cross_rep_tuple_to_list', (1, 2, 3), list[int]),
        ('cross_rep_list_to_set', [3, 1, 2], set[int]),
        ('annotated', 7, Annotated[int, 'meta']),
        ('big_envelope', env, BigEnvelope),
    ]

    for name, val, tp in cases:
        got_enc = encode_as_declared(val, tp)
        ref_enc = _ref_encode_as_declared(val, tp)
        _assert_same_encode_result(got_enc, ref_enc, f'encode_as_declared({name})')
        assert isinstance(got_enc, Ok)

        got_dec = decode_bytes(got_enc.value, tp)
        ref_dec = _ref_decode_bytes(got_enc.value, tp)
        _assert_same_decode_result(got_dec, ref_dec, f'decode_bytes({name})')

        if tp is not EncodedValue:
            parsed: object = json.loads(got_enc.value.decode('utf-8'))
            got_dp = decode_parsed(parsed, tp)
            _assert_same_decode_result(got_dp, ref_dec, f'decode_parsed({name})')

    # Verify opaque IDs round-trip identically
    task_id = TaskRunId._from_uuid(sample_uuid)  # pyright: ignore[reportPrivateUsage]  # SAFETY: constructing test ID fixture without a live DB
    wf_id = WorkflowRunId._from_uuid(sample_uuid)  # pyright: ignore[reportPrivateUsage]  # SAFETY: constructing test ID fixture without a live DB
    q_id = QuarantineId._from_parts(42, sample_uuid)  # pyright: ignore[reportPrivateUsage]  # SAFETY: constructing test ID fixture without a live DB
    w_id = WorkerId._from_int(7)  # pyright: ignore[reportPrivateUsage]  # SAFETY: constructing test ID fixture without a live DB
    ci_id = ChildProcessIncidentId._from_int(19)  # pyright: ignore[reportPrivateUsage]  # SAFETY: constructing test ID fixture without a live DB
    opaque_cases: tuple[tuple[str, object, object], ...] = (
        ('TaskRunId', task_id, TaskRunId),
        ('WorkflowRunId', wf_id, WorkflowRunId),
        ('QuarantineId', q_id, QuarantineId),
        ('WorkerId', w_id, WorkerId),
        ('ChildProcessIncidentId', ci_id, ChildProcessIncidentId),
    )
    for name, val, tp in opaque_cases:
        got_enc = encode_as_declared(val, tp)
        ref_enc = _ref_encode_as_declared(val, tp)
        _assert_same_encode_result(got_enc, ref_enc, name)
        assert isinstance(got_enc, Ok)
        _assert_same_decode_result(decode_bytes(got_enc.value, tp), _ref_decode_bytes(got_enc.value, tp), name)


type _NestedList = int | list[_NestedList]


def test_differential_all_refusal_cases_and_no_value_leakage() -> None:
    secret = 'SUPER_SECRET_USER_VALUE_987654321'

    dc_with_extra = DictPoint(x=1, y=2)
    object.__setattr__(dc_with_extra, secret, 123)

    extra_pm = ExtraAllowPydantic.model_validate({'id': 1, secret: 'leak'})
    invalid_pm = PlainPydantic.model_construct(id='not-an-int', name='ok', score=1.0)

    encode_refusals: list[tuple[str, object, object]] = [
        ('non_finite_nan', float('nan'), float),
        ('non_finite_inf', float('inf'), float),
        ('non_finite_neg_inf', float('-inf'), float),
        ('non_finite_decimal_nan', Decimal('NaN'), Decimal),
        ('non_finite_decimal_inf', Decimal('Infinity'), Decimal),
        ('naive_datetime', datetime(2026, 1, 1, 0, 0), datetime),
        ('utc_underflow', datetime(1, 1, 1, 0, 0, tzinfo=timezone(timedelta(hours=1))), datetime),
        ('utc_overflow', datetime(9999, 12, 31, 23, 59, tzinfo=timezone(timedelta(hours=-1))), datetime),
        ('lone_surrogate_str', f'{secret}\ud800', str),
        ('lone_surrogate_key', {f'{secret}\ud800': 1}, dict[str, int]),
        ('non_str_dict_key', {123: 'v'}, dict[str, str]),
        ('unsupported_type', object(), object),
        ('bool_for_int', True, int),
        ('float_for_int', 1.5, int),
        ('str_for_int', secret, int),
        ('int_for_bool', 1, bool),
        ('extra_dc_attr', dc_with_extra, DictPoint),
        ('extra_pm_attr', extra_pm, ExtraAllowPydantic),
        ('invalid_model_construct', invalid_pm, PlainPydantic),
        ('post_init_rejected', {'n': -5}, ValidatedPositive),
        ('pydantic_validator_rejected', {'count': 0, 'tag': secret}, ConstrainedPydantic),
        ('typed_dict_missing', {'a': 1}, TotalTD),
        ('typed_dict_extra', {'a': 1, 'b': 'x', secret: 9}, TotalTD),
        ('literal_mismatch', secret, Literal['a', 'b']),
        ('union_mismatch', {'kind': 'cash', 'val': secret}, PaymentUnion),
        ('nested_field_error', {'a': 'bad', 'b': 'ok'}, TotalTD),
    ]

    for name, val, tp in encode_refusals:
        got = encode_as_declared(val, tp)
        ref = _ref_encode_as_declared(val, tp)
        _assert_same_encode_result(got, ref, f'refusal encode({name})')
        assert isinstance(got, Err)
        assert secret not in got.error.message, f'{name} leaked user secret in error: {got.error.message!r}'

    decode_refusals: list[tuple[str, bytes, object]] = [
        ('bad_utf8', b'\xff\xfe', str),
        ('bad_utf8_encoded_value', b'abc\xff', EncodedValue),
        ('truncated_json', b'{"a":1', TotalTD),
        ('trailing_garbage', b'{"a":1,"b":"x"} extra', TotalTD),
        ('malformed_after_type_error', b'{"a":"wrong","b":', TotalTD),
        ('missing_field', b'{"a":1}', TotalTD),
        ('extra_field', f'{{"a":1,"b":"ok","{secret}":1}}'.encode(), TotalTD),
        ('wrong_kind_root', b'123', TotalTD),
        ('wrong_kind_nested', b'{"a":true,"b":"ok"}', TotalTD),
        ('bad_base64', b'"not!valid!b64"', bytes),
        ('bad_uuid', f'"{secret}"'.encode(), uuid.UUID),
        ('bad_datetime', f'"{secret}"'.encode(), datetime),
        ('naive_datetime_wire', b'"2026-01-01T00:00:00"', datetime),
        ('bad_date', f'"{secret}"'.encode(), date),
        ('bad_time', f'"{secret}"'.encode(), time),
        ('bad_decimal', f'"{secret}"'.encode(), Decimal),
        ('decimal_nan_wire', b'"NaN"', Decimal),
        ('bad_enum', f'"{secret}"'.encode(), Color),
        ('bad_literal', f'"{secret}"'.encode(), Literal['a', 'b']),
        ('bad_tuple_len', b'[1]', tuple[int, str]),
        ('bad_dict_key_enum', f'{{"{secret}":[1]}}'.encode(), dict[Color, list[int]]),
        ('bad_union_none', b'null', int | str),
        ('bad_union_record', f'{{"kind":"unknown","x":"{secret}"}}'.encode(), PaymentUnion),
    ]

    for name, raw, tp in decode_refusals:
        got = decode_bytes(raw, tp)
        ref = _ref_decode_bytes(raw, tp)
        _assert_same_decode_result(got, ref, f'refusal decode({name})')
        assert isinstance(got, Err)
        assert secret not in got.error.message, f'{name} leaked user secret in error: {got.error.message!r}'

    # Duplicate keys in JSON must be rejected at decode time
    dup_res = decode_bytes(b'{"a":1,"a":2,"b":"ok"}', TotalTD)
    assert isinstance(dup_res, Err) and isinstance(dup_res.error, BytesNotJson)

    # Nesting depth bounds: 200 accepted on encode, 201 refused
    deep_ok: _NestedList = 1
    for _ in range(200):
        deep_ok = [deep_ok]
    deep_bad = [deep_ok]
    assert isinstance(encode_value(deep_ok), Ok)
    res_bad = encode_value(deep_bad)
    assert isinstance(res_bad, Err) and isinstance(res_bad.error, NestingTooDeep)

    # Decode nesting depth > 300 refused cleanly without stack overflow
    deep_json = b'[' * 305 + b'1' + b']' * 305
    res_deep_dec = decode_bytes(deep_json, object)
    assert isinstance(res_deep_dec, Err) and isinstance(res_deep_dec.error, BytesNotJson)


def test_reentrant_user_property_and_destructor_do_not_deadlock() -> None:
    """User property access and object finalization during encode may re-enter the codec without deadlock."""
    reentered: list[bytes] = []

    class ReentrantPayload:
        def __init__(self, n: int) -> None:
            self._n = n

        def __del__(self) -> None:
            res = encode_as_declared({'deleted': self._n}, dict[str, int])
            if isinstance(res, Ok):
                reentered.append(res.value)

    class CustomMapping(Mapping[str, int]):
        def __init__(self, inner: dict[str, int]) -> None:
            self._inner = inner

        def __getitem__(self, key: str) -> int:
            return self._inner[key]

        def __iter__(self) -> Iterator[str]:
            return iter(self._inner)

        def __len__(self) -> int:
            return len(self._inner)

        def items(self) -> ItemsView[str, int]:
            inner = encode_as_declared(SlottedPoint(x=1, y=2.0), SlottedPoint)
            assert isinstance(inner, Ok)
            reentered.append(inner.value)
            dec = decode_bytes(inner.value, SlottedPoint)
            assert isinstance(dec, Ok)
            _ = ReentrantPayload(7)
            return self._inner.items()

    m = CustomMapping({'a': 1, 'b': 2})
    stepper = plan_of(dict[str, int]).start_encode(m)
    res = stepper.step(5_000)
    assert res is not None
    # SAFETY: `EncodeStepper.step` with `as_output=False` returns `(bool, bytes)` when finished.
    ok, payload = cast('tuple[bool, bytes]', res)
    assert ok and payload == b'{"a":1,"b":2}'
    assert len(reentered) >= 1


def test_time_sliced_encode_and_decode_steppers_match_one_shot() -> None:
    items = [SlottedPoint(x=i, y=i * 0.5, label=f'item-{i}') for i in range(10_000)]
    plan = plan_of(list[SlottedPoint])

    one_shot_ok, one_shot_bytes = plan.encode_bytes(items)
    assert one_shot_ok
    # SAFETY: `TypePlan.encode_bytes` returns `(True, bytes)` on success.
    expected_bytes = cast('bytes', one_shot_bytes)

    # Tiny 1-microsecond budget forces multiple Pause yields across the 10k items
    enc_stepper = plan.start_encode(items, as_output=False)
    enc_pauses = 0
    while True:
        stepped = enc_stepper.step(1)
        if stepped is None:
            enc_pauses += 1
            continue
        # SAFETY: `EncodeStepper.step` with `as_output=False` returns `(bool, bytes)` when finished.
        ok, payload = cast('tuple[bool, bytes]', stepped)
        assert ok
        assert payload == expected_bytes
        break
    assert enc_pauses >= 1

    # Zero-copy EncodedOutput stepper also matches byte-for-byte
    out_stepper = plan.start_encode(items, as_output=True)
    while True:
        stepped = out_stepper.step(50)
        if stepped is None:
            continue
        # SAFETY: `EncodeStepper.step` with `as_output=True` returns `(bool, EncodedOutput)` when finished.
        ok, output_handle = cast('tuple[bool, _core.EncodedOutput]', stepped)
        assert ok
        assert len(output_handle) == len(expected_bytes)
        assert output_handle.to_bytes() == expected_bytes
        break

    # Sliced decode stepper yields and produces exact equal objects
    dec_stepper = plan.start_decode(expected_bytes)
    dec_pauses = 0
    while True:
        stepped = dec_stepper.step(1)
        if stepped is None:
            dec_pauses += 1
            continue
        # SAFETY: `DecodeStepper.step` returns `(True, list[SlottedPoint])` for `plan_of(list[SlottedPoint])`.
        ok, decoded = cast('tuple[bool, list[SlottedPoint]]', stepped)
        assert ok
        assert decoded == items
        break
    assert dec_pauses >= 1


def test_size_limit_stops_walk_immediately() -> None:
    """Encoding stops as soon as the byte bound is crossed instead of materializing the whole value."""
    huge = ['x' * 100 for _ in range(500_000)]  # would be ~51 MiB if walked fully
    plan = plan_of(list[str])

    t0 = time_mod.perf_counter()
    ok, payload = plan.encode_bytes(huge, limit=1_024)
    elapsed_ms = (time_mod.perf_counter() - t0) * 1_000.0

    assert not ok
    # SAFETY: `TypePlan.encode_bytes` returns `(False, (phase, failure))` on refusal.
    phase, failure = cast('tuple[str, EncodeFailure]', payload)
    assert phase == 'over_bound'
    assert isinstance(failure, AboveStoredMaximum)
    assert failure.limit_bytes == 1_024
    assert elapsed_ms < 50.0, f'size-limit walk took {elapsed_ms:.1f} ms; should stop immediately'


class _CorpusGenModule(Protocol):
    TARGET_SIZES: dict[str, int]
    DEFAULT_SEED: int

    def generate_order_batch(self, target_bytes: int, seed: int) -> bytes: ...
    def generate_document(self, target_bytes: int, seed: int) -> bytes: ...
    def generate_event_batch(self, target_bytes: int, seed: int) -> bytes: ...


class _CorpusModelsModule(Protocol):
    OrderBatch: type[object]
    Document: type[object]
    EventBatch: type[object]


def _load_module(name: str, path: Path) -> object:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_shared_realistic_corpus_round_trip() -> None:
    """Verify the shared realistic corpus models decode and re-encode byte-for-byte."""
    corpus_dir = Path(__file__).resolve().parents[4] / 'crossclient' / 'bench_corpus'
    # SAFETY: `crossclient/bench_corpus/generate.py` exposes the `_CorpusGenModule` protocol attributes.
    gen = cast('_CorpusGenModule', _load_module('_perennial_bench_generate', corpus_dir / 'generate.py'))
    # SAFETY: `crossclient/bench_corpus/models_py.py` exposes the `_CorpusModelsModule` dataclass types.
    models = cast('_CorpusModelsModule', _load_module('_perennial_bench_models_py', corpus_dir / 'models_py.py'))

    datasets: tuple[tuple[str, type[object], Callable[[int, int], bytes]], ...] = (
        ('order_batch', models.OrderBatch, gen.generate_order_batch),
        ('document', models.Document, gen.generate_document),
        ('event_batch', models.EventBatch, gen.generate_event_batch),
    )

    for size_name in ('1kb', '100kb'):
        target = gen.TARGET_SIZES[size_name]
        for dataset, model_cls, builder in datasets:
            raw_bytes = builder(target, gen.DEFAULT_SEED)
            decoded = decode_bytes(raw_bytes, model_cls)
            assert isinstance(decoded, Ok), f'{dataset}_{size_name} decode failed: {decoded}'
            reencoded = encode_as_declared(decoded.value, model_cls)
            assert isinstance(reencoded, Ok), f'{dataset}_{size_name} re-encode failed: {reencoded}'
            assert reencoded.value == raw_bytes, f'{dataset}_{size_name} round-trip bytes differed!'


class _Text(str):
    """A subclass of `str`: the inline path of a record takes only an exact `str`."""


class _Access(enum.IntFlag):
    READ = 1
    WRITE = 2


class _Corner(enum.Enum):
    """The JSON text of its member is an array."""

    ORIGIN = (0, 0)


@dataclass
class _Named:
    name: str


@dataclass
class _Granted:
    access: _Access


@dataclass
class _Placed:
    corner: _Corner


def test_a_str_subclass_in_a_flat_record_takes_the_full_walk() -> None:
    assert encode_as_declared(_Named(_Text('ada')), _Named) == Ok(b'{"name":"ada"}')


def test_a_combination_of_an_int_flag_in_a_flat_record_takes_the_full_walk() -> None:
    # The combination is a value of the class that the plan lists as no member.
    assert encode_as_declared(_Granted(_Access.READ | _Access.WRITE), _Granted) == Ok(b'{"access":3}')


def test_an_enum_whose_text_nests_at_the_depth_bound_takes_the_full_walk() -> None:
    # The record stands in the lists at the last level below the bound, so its field stands at the bound, where the
    # array of the member is one level too many.
    declared: object = _Placed
    value: object = _Placed(_Corner.ORIGIN)
    for _ in range(MAX_VALUE_JSON_DEPTH - 1):
        declared = types.GenericAlias(list, (declared,))
        value = [value]
    encoded = encode_as_declared(value, declared)
    assert isinstance(encoded, Err) and isinstance(encoded.error, NestingTooDeep), encoded


def test_encode_two_fault_values_refuse_first_fault_in_text_order() -> None:
    """When an encoded value has two faults, the single-pass native walk refuses the first fault in text order."""
    # Lone surrogate before NaN -> lone surrogate wins (CoreRefusedValue, not NumberNotFinite)
    r1 = encode_value(['\ud800', float('nan')])
    assert isinstance(r1, Err) and isinstance(r1.error, CoreRefusedValue), r1
    assert 'surrogate' in r1.error.detail

    # NaN before lone surrogate -> NaN wins (NumberNotFinite)
    r2 = encode_value([float('nan'), '\ud800'])
    assert isinstance(r2, Err) and isinstance(r2.error, NumberNotFinite), r2

    # >4300-digit integer before NaN -> integer digit limit wins in the same pass
    r3 = encode_value([10**4300, float('nan')])
    assert isinstance(r3, Err) and isinstance(r3.error, CoreRefusedValue), r3
    assert '4300' in r3.error.detail

    # NaN before >4300-digit integer -> NaN wins
    r4 = encode_value([float('nan'), 10**4300])
    assert isinstance(r4, Err) and isinstance(r4.error, NumberNotFinite), r4

    # Even if Python's process-wide int digit limit is raised above 4300, the wire rule still refuses 10**4300 first
    prev = sys.get_int_max_str_digits()
    try:
        sys.set_int_max_str_digits(5000)
        r5 = encode_value([10**4300, float('nan')])
        assert isinstance(r5, Err) and isinstance(r5.error, CoreRefusedValue), r5
        assert '4300' in r5.error.detail
    finally:
        sys.set_int_max_str_digits(prev)

    # Reserved engine key before NaN -> engine key wins (no user key leaked)
    r6 = encode_value([{'__h_secret': 1}, float('nan')])
    assert isinstance(r6, Err) and isinstance(r6.error, CoreRefusedValue), r6
    assert 'reserved engine key' in r6.error.detail
    assert '__h_secret' not in r6.error.detail

    # NaN before reserved engine key -> NaN wins
    r7 = encode_value([float('nan'), {'__h_secret': 1}])
    assert isinstance(r7, Err) and isinstance(r7.error, NumberNotFinite), r7


@dataclass
class _UnslottedFive:
    a: int
    b: int
    c: int
    d: int
    e: int


@dataclass
class _UnslottedCompound:
    label: str
    inner: _UnslottedFive
    items: list[_UnslottedFive]


@dataclass
class _UnslottedDictBox:
    d: dict[str, int]


@dataclass
class _UnslottedEmpty:
    pass


@dataclass
class _UnslottedWithDefaults:
    a: int = 42
    b: str = 'hello'


@dataclass(slots=True)
class _SlottedBase:
    x: int


@dataclass
class _HybridSubclass(_SlottedBase):
    y: int


def test_unslotted_dataclass_encode_does_not_materialize_dict() -> None:
    """Encoding unslotted dataclasses (typed flat, typed compound, and untyped) must not force `__dict__` creation."""
    import gc
    import tracemalloc

    count = 5_000
    tracemalloc.start()
    try:
        flat_items = [_UnslottedFive(i, i + 1, i + 2, i + 3, i + 4) for i in range(count)]
        compound_items = [
            _UnslottedCompound('row', _UnslottedFive(i, 1, 2, 3, 4), [])
            for i in range(count)
        ]
        gc.collect()
        before, _ = tracemalloc.get_traced_memory()

        enc_flat_typed = encode_as_declared(flat_items, list[_UnslottedFive])
        assert isinstance(enc_flat_typed, Ok), enc_flat_typed
        del enc_flat_typed

        enc_flat_untyped = encode_value(flat_items)
        assert isinstance(enc_flat_untyped, Ok), enc_flat_untyped
        del enc_flat_untyped

        enc_compound_typed = encode_as_declared(compound_items, list[_UnslottedCompound])
        assert isinstance(enc_compound_typed, Ok), enc_compound_typed
        del enc_compound_typed

        enc_compound_untyped = encode_value(compound_items)
        assert isinstance(enc_compound_untyped, Ok), enc_compound_untyped
        del enc_compound_untyped

        gc.collect()
        after_encode, _ = tracemalloc.get_traced_memory()
        delta_per_obj = (after_encode - before) / (3 * count)
        assert delta_per_obj < 8.0, (
            f'encoding materialized __dict__ ({delta_per_obj:.1f} B/obj across {3 * count} unslotted dataclasses)'
        )

        # Touching __dict__ afterwards must allocate the deferred dicts (~64 B/obj on CPython 3.13),
        # proving the objects genuinely remained inline-values throughout encoding.
        for item in flat_items:
            _ = item.__dict__
        gc.collect()
        after_dict, _ = tracemalloc.get_traced_memory()
        dict_delta = (after_dict - after_encode) / count
        assert dict_delta >= 48.0, f'expected deferred __dict__ creation (~64 B/obj), got {dict_delta:.1f} B/obj'
    finally:
        tracemalloc.stop()


def test_unslotted_dataclass_undeclared_member_edge_cases() -> None:
    """Zero-__dict__ undeclared detection must refuse every undeclared-member form with exact paths."""
    # Flat typed & untyped: extra int, extra None, extra aliased field, extra class object
    for extra_val in (99, None, 1, _UnslottedFive):
        obj = _UnslottedFive(1, 2, 3, 4, 5)
        object.__setattr__(obj, 'extra', extra_val)
        r_typed = encode_as_declared(obj, _UnslottedFive)
        assert r_typed == Err(MemberNotInType('[entry 5]')), (extra_val, r_typed)
        r_untyped = encode_value(obj)
        assert r_untyped == Err(MemberNotInType('[entry 5]')), (extra_val, r_untyped)

    # Compound typed & untyped
    comp = _UnslottedCompound('ok', _UnslottedFive(1, 2, 3, 4, 5), [])
    object.__setattr__(comp, 'extra', 1)
    assert encode_as_declared(comp, _UnslottedCompound) == Err(MemberNotInType('[entry 3]'))
    assert encode_value(comp) == Err(MemberNotInType('[entry 3]'))

    # 1-field dict box: clean, pre-materialized, dirty, and cyclic self-dict
    box_clean = _UnslottedDictBox(d={'k': 1})
    assert encode_as_declared(box_clean, _UnslottedDictBox) == Ok(b'{"d":{"k":1}}')
    assert encode_value(box_clean) == Ok(b'{"d":{"k":1}}')

    box_mat = _UnslottedDictBox(d={'k': 2})
    _ = box_mat.__dict__
    assert encode_as_declared(box_mat, _UnslottedDictBox) == Ok(b'{"d":{"k":2}}')
    assert encode_value(box_mat) == Ok(b'{"d":{"k":2}}')

    box_dirty = _UnslottedDictBox(d={'k': 3})
    object.__setattr__(box_dirty, 'extra', 1)
    assert encode_as_declared(box_dirty, _UnslottedDictBox) == Err(MemberNotInType('[entry 1]'))
    assert encode_value(box_dirty) == Err(MemberNotInType('[entry 1]'))

    box_self = _UnslottedDictBox(d={})
    box_self.d = box_self.__dict__  # type: ignore[assignment]  # SAFETY: deliberate cyclic self-dict edge case
    object.__setattr__(box_self, 'extra', 1)
    assert encode_as_declared(box_self, _UnslottedDictBox) == Err(MemberNotInType('[entry 1]'))
    assert encode_value(box_self) == Err(MemberNotInType('[entry 1]'))

    # 0-field dataclass: clean vs dirty
    empty_clean = _UnslottedEmpty()
    assert encode_as_declared(empty_clean, _UnslottedEmpty) == Ok(b'{}')
    assert encode_value(empty_clean) == Ok(b'{}')
    empty_dirty = _UnslottedEmpty()
    object.__setattr__(empty_dirty, 'extra', 1)
    assert encode_as_declared(empty_dirty, _UnslottedEmpty) == Err(MemberNotInType('[entry 0]'))
    assert encode_value(empty_dirty) == Err(MemberNotInType('[entry 0]'))

    # Hybrid slotted base + dict subclass: clean vs dirty
    hybrid_clean = _HybridSubclass(x=1, y=2)
    assert encode_as_declared(hybrid_clean, _HybridSubclass) == Ok(b'{"x":1,"y":2}')
    assert encode_value(hybrid_clean) == Ok(b'{"x":1,"y":2}')
    hybrid_dirty = _HybridSubclass(x=1, y=2)
    object.__setattr__(hybrid_dirty, 'extra', 3)
    assert encode_as_declared(hybrid_dirty, _HybridSubclass) == Err(MemberNotInType('[entry 1]'))
    assert encode_value(hybrid_dirty) == Err(MemberNotInType('[entry 1]'))

    # Deleted required field + extra member -> MemberNotInType must precede AttributeError
    del_req = _UnslottedFive(1, 2, 3, 4, 5)
    del del_req.a
    object.__setattr__(del_req, 'extra', 99)
    assert encode_as_declared(del_req, _UnslottedFive) == Err(MemberNotInType('[entry 4]'))
    assert encode_value(del_req) == Err(MemberNotInType('[entry 4]'))

    # Deleted non-trailing defaulted field + extra with identical value -> caught by exact-order check
    del_def = _UnslottedWithDefaults()
    del del_def.a
    object.__setattr__(del_def, 'extra', 42)
    assert encode_as_declared(del_def, _UnslottedWithDefaults) == Err(MemberNotInType('[entry 1]'))
    assert encode_value(del_def) == Err(MemberNotInType('[entry 1]'))

    # Out-of-order construction via object.__new__ -> clean falls back safely, dirty still refused
    ooo_clean = object.__new__(_UnslottedFive)
    ooo_clean.e = 5
    ooo_clean.d = 4
    ooo_clean.c = 3
    ooo_clean.b = 2
    ooo_clean.a = 1
    assert encode_as_declared(ooo_clean, _UnslottedFive) == Ok(b'{"a":1,"b":2,"c":3,"d":4,"e":5}')
    assert encode_value(ooo_clean) == Ok(b'{"a":1,"b":2,"c":3,"d":4,"e":5}')
    object.__setattr__(ooo_clean, 'extra', 6)
    assert encode_as_declared(ooo_clean, _UnslottedFive) == Err(MemberNotInType('[entry 5]'))
    assert encode_value(ooo_clean) == Err(MemberNotInType('[entry 5]'))


def test_frozen_slotted_dataclass_encode_uses_single_pass_zero_python_allocs() -> None:
    """Regression guard: `@dataclass(frozen=True, slots=True)` must take the single-pass fast path, not re-decode."""
    import gc
    import tracemalloc

    items = [SlottedPoint(x=i, y=i * 0.5, label=f'item-{i}') for i in range(10_000)]
    plan = plan_of(list[SlottedPoint])
    gc.collect()
    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        base_cur, _ = tracemalloc.get_traced_memory()
        ok, output = plan.encode_output(items)
        assert ok
        _, peak_bytes = tracemalloc.get_traced_memory()
        del output
        peak_delta = max(0, peak_bytes - base_cur)
        assert peak_delta < 65_536, (
            f'frozen dataclass encode_output allocated {peak_delta} Python bytes (likely fell back to cross-rep)'
        )
    finally:
        tracemalloc.stop()
