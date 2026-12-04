"""The one-pass encoder of the ok value of a result (``core.encode_ok_value``).

Every value the encoder writes has the stored text of the Python codec
(``encode_returned_result`` then ``dumps_json``). Every value the Python codec
refuses is refused by the encoder (``WalkRefused`` or ``UnitRaised``), and the
run ends with ``WORKER_SERIALIZATION_ERROR`` and a text that names the first
position that fails. The encoder runs no other path on a refused value.
"""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import decimal
import enum
import json
import random
import socket
import threading
import tracemalloc
import uuid
from collections import namedtuple
from collections.abc import Callable
from types import SimpleNamespace
from typing import Annotated, Any, Final, Literal, Optional, Union

import pydantic
import pytest
from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    ValidationInfo,
    field_serializer,
    field_validator,
    model_validator,
)

from horsies import _core as core
from horsies.core.codec import encode_plan as encode_plan_module
from horsies.core.codec import typed
from horsies.core.codec.encode_plan import (
    EncodePlanCompiled,
    NoEncodePlan,
    compile_encode_plan,
    encode_plan_of,
    walk_refusal_text,
)
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS
from horsies.core.codec.json_io import dumps_json
from horsies.core.codec.json_value import JsonValue
from horsies.core.types.result import Ok
from horsies.core.worker import child_runner
from horsies.core.worker.child_frames import (
    MAX_BODY_BYTES,
    RssMb,
    SharedResultFrame,
    StartReported,
    encode_child_frame,
)
from horsies.core.worker.child_main import write_child_frame
from horsies.core.worker.run_return import (
    NothingRaised,
    ResultEnvelope,
    ResultFailed,
    ResultSucceeded,
)
from tests.fixtures.run_return import STARTED_AT

pytestmark = [
    pytest.mark.unit,
    pytest.mark.filterwarnings('ignore::UserWarning'),
]

SEED: Final = 20261202
BLOCK_BYTES: Final = 1 << 20
"""The bytes of one full block of the encoder output."""

ENVELOPE_HEAD: Final = '{"__h_task_result__":true,"ok":'
ENVELOPE_TAIL: Final = ',"err":null}'
SERIALIZATION_ERROR: Final = 'WORKER_SERIALIZATION_ERROR'


class Row(BaseModel):
    a: str
    b: int = 3
    c: float
    d: Optional[str] = None


class SubRow(Row):
    extra: int = 1


class Stamped(BaseModel):
    ts: datetime.datetime
    rows: list[Row]


class StampedBlob(BaseModel):
    ts: datetime.datetime
    blob: str


@dataclasses.dataclass
class Plain:
    x: int
    _hidden: str = 'a'


@dataclasses.dataclass(slots=True)
class Slotted:
    x: int
    y: Optional[float] = None


@dataclasses.dataclass(slots=True)
class SlottedWithProperty:
    x: int
    y: int = 0


SLOTTED_PROPERTY_READS: list[int] = []
"""The reads of the property that replaces a slot of ``SlottedWithProperty``."""


def _read_x(self: SlottedWithProperty) -> int:
    SLOTTED_PROPERTY_READS.append(1)
    return 99


@dataclasses.dataclass
class WithHiddenJson:
    _v: JsonValue


@dataclasses.dataclass
class EngineKey:
    __h_task_result__: int


class Alpha(BaseModel):
    kind: Literal['a']
    v: int


class Beta(BaseModel):
    kind: Literal['b']
    w: str


class Holder(BaseModel):
    item: Annotated[Union[Alpha, Beta], Field(discriminator='kind')]


class RowsA(BaseModel):
    kind: Literal['a']
    rows: list[Row]


class RowsB(BaseModel):
    kind: Literal['b']
    names: list[str]


class RowUnion(BaseModel):
    item: Annotated[Union[RowsA, RowsB], Field(discriminator='kind')]


def _pick(value: Any) -> str:
    return value.kind if hasattr(value, 'kind') else value['kind']


class CallableUnion(BaseModel):
    item: Annotated[
        Union[Annotated[Alpha, Tag('a')], Annotated[Beta, Tag('b')]],
        Discriminator(_pick),
    ]


class Color(enum.Enum):
    red = 1


class WithEnum(BaseModel):
    color: Color


class Hooked(BaseModel):
    a: int

    @field_validator('a')
    @classmethod
    def keep(cls, value: int) -> int:
        return value


class Sibling(BaseModel):
    kind: str
    a: int

    @field_validator('a')
    @classmethod
    def positive_for_x(cls, value: int, info: ValidationInfo) -> int:
        if (info.data or {}).get('kind') == 'x' and value < 0:
            raise ValueError('negative for x')
        return value


class Excluded(BaseModel):
    a: int
    b: int = Field(default=0, exclude=True)


class Serialized(BaseModel):
    a: int

    @field_serializer('a')
    def keep_a(self, value: int) -> int:
        return value


class Modeled(BaseModel):
    a: int

    @model_validator(mode='after')
    def keep(self) -> 'Modeled':
        return self


class Aliased(BaseModel):
    a: int = Field(alias='b')


class PostInit(BaseModel):
    a: int

    def model_post_init(self, __context: Any) -> None:
        return None


@dataclasses.dataclass
class DataclassPostInit:
    x: int

    def __post_init__(self) -> None:
        return None


@dataclasses.dataclass
class NoInit:
    x: int
    y: int = dataclasses.field(default=1, init=False)


class Stripped(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    a: str


class Tree(BaseModel):
    v: int
    kids: list['Tree'] = []


Tree.model_rebuild()


class Str2(str):
    pass


class Int2(int):
    pass


class Float2(float):
    pass


class List2(list):  # type: ignore[type-arg]
    pass


class Dict2(dict):  # type: ignore[type-arg]
    pass


Tuple2 = namedtuple('Tuple2', 'a b')


class Number(enum.IntEnum):
    one = 1


FLOATS: Final = [
    0.0, -0.0, 1.0, 0.1, 1e-5, 1e22, 1e16, 5e-324, 2.2250738585072014e-308,
    1.7976931348623157e308, 0.0001, 9.999999999999999e-05, 1000000000000000.0,
    -1.5e-7, float('nan'), float('inf'), -float('inf'),
]
INTS: Final = [
    0, -1, 2**63 - 1, 2**63, -(2**63), -(2**63) - 1, 2**64 - 1, 2**64,
    10**4299, -(10**4299), 10**4300,
]
STRINGS: Final = [
    '', 'a', 'é', '€', '😀', '\x7f', ' ', ' ', '\x00', '\x1f',
    '"\\', 'a\nb\tc', '\ud800', 'x\udfffy',
]


def today(value: Any, ok_type: Any) -> tuple[str, str]:
    """The outcome of the Python codec: its text, or its refusal class."""
    try:
        envelope = typed.encode_returned_result(Ok(value), ok_type)
    except Exception as exc:
        return ('refused', type(exc).__name__)
    written = dumps_json(envelope)
    if written.is_ok():
        return ('text', written.ok_value)
    return ('refused', 'dumps_json')


def plan_of(ok_type: Any) -> core.EncodePlan:
    compiled = encode_plan_of(ok_type)
    assert isinstance(compiled, EncodePlanCompiled), compiled
    return compiled.plan


def written_of(value: Any, ok_type: Any) -> Any:
    """What ``encode_ok_value`` gives for ``value``: ``EncodedText``,
    ``WalkRefused``, ``UnitRaised`` or ``ResultOverBound``."""
    return core.encode_ok_value(plan_of(ok_type), value, NO_EXCLUDED_SPANS)


def text_of(written: Any) -> str:
    assert isinstance(written, core.EncodedText), f'{written!r}'
    return written.decoded_text()


def ran_pydantic(written: Any) -> bool:
    """Whether a codec of the plan ran on the value: it wrote through a unit
    (``unit_calls``), or a unit raised."""
    match written:
        case core.EncodedText():
            return written.unit_calls > 0
        case core.UnitRaised():
            return True
        case _:
            return False


def outcome_of(ok_type: Any, value: Any) -> tuple[str, str, str]:
    """The result of the run for an ok ``value``: ``('text', text, '')``;
    ``('error', code, message)`` for a refusal; ``('raised', name, '')`` for an
    exception that is not a refusal of the codec."""
    task = SimpleNamespace(task_ok_type=ok_type)
    try:
        encoded = child_runner._encode_task_outcome(  # pyright: ignore[reportPrivateUsage]
            'task', task, Ok(value), NO_EXCLUDED_SPANS,
        )
    except Exception as exc:
        return ('raised', type(exc).__name__, '')
    text = encoded.envelope.text
    if isinstance(text, core.EncodedText):
        return ('text', text.decoded_text(), '')
    err = json.loads(text)['err']
    if err is None:
        return ('text', text, '')
    code = err['error_code']['__builtin_task_code__']
    return ('error', code, err['message'])


def assert_same_as_today(value: Any, ok_type: Any) -> None:
    """The run gives the text of the Python codec, or refuses a value that the
    Python codec refuses. A type with no plan takes the earlier path, so the
    comparison runs for it too."""
    old = today(value, ok_type)
    new = outcome_of(ok_type, value)
    match old:
        case ('text', text):
            assert new == ('text', text, ''), f'{ok_type!r} {value!r:.120}'
        case ('refused', _):
            assert new[0] in ('error', 'raised'), f'{ok_type!r} {value!r:.120} {new}'
            if new[0] == 'error':
                assert new[1] == SERIALIZATION_ERROR


def corpus() -> list[tuple[Any, Any]]:
    now = datetime.datetime(2020, 1, 2, 3, 4, 5, 6, tzinfo=datetime.timezone.utc)
    cases: list[tuple[Any, Any]] = [
        (bool, True), (int, True), (float, 1), (float, True), (str, 'x'),
        (type(None), None), (Optional[str], None),
        (tuple[int, str], (1, 'a')), (tuple[int, str], (1,)),
        (tuple[int, ...], (1, 2, 3)), (tuple[int, ...], [1, 2]),
        (list[int], (1, 2)), (list[int], [True]), (list[float], [1, 2.5]),
        (dict[str, float], {'a': 1}), (dict[int, int], {1: 2}),
        (Literal[1, 2], 1), (Literal[1, 2], True), (Literal['a'], 'b'),
        (Row, Row(a='x', c=1.5)), (Row, Row.model_construct(a='x', c=1)),
        (Row, Row.model_construct(a=1, c=1.0)), (Row, Row.model_construct(a='x')),
        (Row, SubRow(a='x', c=1.0)), (list[Row], [SubRow(a='x', c=1.0)]),
        (Row, {'a': 'x', 'c': 1.0}), (list[Row], [Row(a='x', c=1.5)] * 3),
        (Stamped, Stamped(ts=now, rows=[Row(a='é', c=2.0)])),
        (Stamped, Stamped.model_construct(ts='2020-01-01T00:00:00', rows=[])),
        (list[datetime.datetime], [now, now]),
        (Plain, Plain(x=1)), (Plain, Plain(x=1, _hidden='z')),
        (Slotted, Slotted(x=1)), (Slotted, Slotted(x=1, y=1)),
        (Holder, Holder(item=Alpha(kind='a', v=1))),
        (Holder, Holder(item=Beta(kind='b', w='s'))),
        (Holder, Holder.model_construct(item=Alpha.model_construct(kind='b', v=1))),
        (WithEnum, WithEnum(color=Color.red)),
        (Hooked, Hooked(a=1)), (Hooked, Hooked.model_construct(a='s')),
        (JsonValue, {'a': [1, 2.5, None, True, 'x', {'b': {}}]}),
        (dict[str, JsonValue], {'a': b'x'}), (dict[str, JsonValue], {'a': (1,)}),
        (dict[str, int], {'__h_a': 1}), (dict[str, int], {'__horsies_a': 1}),
        (dict[str, int], {'__builtin_task_code__': 1}),
    ]
    for number in FLOATS:
        cases += [(float, number), (list[float], [number, 1.0]), (float | int, number)]
    for number in INTS:
        cases += [(int, number), (list[int], [number]), (int | str, number)]
    for text in STRINGS:
        cases += [
            (str, text), (list[str], [text]), (dict[str, int], {text: 1}),
            (Row, Row(a=text, b=1, c=1.0)),
        ]
    return cases


# ---- 1. The text of the Python codec ----


CORPUS: Final = corpus()


@pytest.mark.parametrize(
    ('ok_type', 'value'), CORPUS, ids=[f'case{index}' for index in range(len(CORPUS))],
)
def test_text_is_the_text_of_the_python_codec(ok_type: Any, value: Any) -> None:
    assert_same_as_today(value, ok_type)


@pytest.mark.parametrize(
    ('number', 'text'),
    [
        (1e-05, '1e-05'),
        (1e16, '1e+16'),
        (5e-324, '5e-324'),
        (-0.0, '-0.0'),
        (1.7976931348623157e308, '1.7976931348623157e+308'),
        (0.0001, '0.0001'),
        (1000000000000000.0, '1000000000000000.0'),
        (123.0, '123.0'),
    ],
)
def test_float_text_vectors_are_the_text_of_the_python_codec(
    number: float, text: str,
) -> None:
    written = text_of(written_of(number, float))

    assert written == f'{ENVELOPE_HEAD}{text}{ENVELOPE_TAIL}'
    assert today(number, float) == ('text', written)


# ---- 2 and 3. Generated values, the same as the Python codec ----


def nested_lists(depth: int) -> Any:
    value: Any = 1
    for _ in range(depth):
        value = [value]
    return value


@pytest.mark.parametrize('depth', [1, 50, 199, 200, 201, 202, 250, 400])
def test_nested_containers_at_the_depth_bound(depth: int) -> None:
    assert_same_as_today(nested_lists(depth), JsonValue)


@pytest.mark.parametrize('depth', [1, 50, 98, 99, 100, 101, 150])
def test_nested_records_at_the_depth_bound(depth: int) -> None:
    value = Tree(v=1)
    for _ in range(depth):
        value = Tree(v=1, kids=[value])
    assert_same_as_today(value, Tree)


def random_json(rng: random.Random, depth: int = 0) -> Any:
    kind = rng.randrange(8 if depth < 4 else 5)
    match kind:
        case 0:
            return None
        case 1:
            return rng.choice([True, False])
        case 2:
            return rng.choice(INTS)
        case 3:
            return rng.choice(FLOATS)
        case 4:
            return rng.choice(STRINGS + ['k'])
        case 5:
            return [random_json(rng, depth + 1) for _ in range(rng.randrange(4))]
        case 6:
            return {
                rng.choice(STRINGS + ['k1', 'k2']): random_json(rng, depth + 1)
                for _ in range(rng.randrange(4))
            }
        case _:
            return rng.random()


def test_generated_json_values_have_the_text_of_the_python_codec() -> None:
    rng = random.Random(SEED)
    for _ in range(2000):
        assert_same_as_today(random_json(rng), JsonValue)


def test_generated_record_lists_have_the_text_of_the_python_codec() -> None:
    rng = random.Random(SEED + 1)
    for _ in range(300):
        rows = [
            Row.model_construct(
                a=rng.choice(STRINGS), b=rng.choice([1, 2**70]),
                c=rng.choice(FLOATS), d=rng.choice([None, 'x']),
            )
            for _ in range(rng.randrange(5))
        ]
        assert_same_as_today(rows, list[Row])


def test_generated_tagged_unions_have_the_text_of_the_python_codec() -> None:
    rng = random.Random(SEED + 2)
    for _ in range(300):
        tag = rng.choice(['a', 'b', 'c'])
        branch = rng.choice([
            Alpha.model_construct(kind=tag, v=rng.choice(INTS)),
            Beta.model_construct(kind=tag, w=rng.choice(STRINGS)),
        ])
        assert_same_as_today(Holder.model_construct(item=branch), Holder)


# ---- 4. A direct node writes an exact value and skips pydantic ----


EXACT_VALUES: Final[list[tuple[Any, Any]]] = [
    (bool, True), (int, 5), (float, 1.5), (str, 's'), (type(None), None),
    (list[int], [1, 2]), (tuple[int, str], (1, 'a')), (tuple[int, ...], (1, 2)),
    (dict[str, int], {'a': 1}), (Optional[int], None), (Optional[int], 3),
    (Literal['a', 'b'], 'a'), (Literal[1, 2], 2), (Literal[True], True),
    (int | str, 3), (float | int, 1.5), (Row, Row(a='x', c=1.5)),
    (list[Row], [Row(a='x', c=1.5)]),
]

OTHER_TYPES: Final[list[tuple[Any, Any]]] = [
    (str, Str2('s')), (int, Int2(5)), (float, Float2(1.5)), (list[int], List2([1])),
    (dict[str, int], Dict2(a=1)), (tuple[int, str], Tuple2(1, 'a')),
    (float, 1), (int, True), (Literal['a'], Str2('a')), (Row, SubRow(a='x', c=1.0)),
    (list[Row], [SubRow(a='x', c=1.0)]),
]


@pytest.mark.parametrize(('ok_type', 'value'), EXACT_VALUES)
def test_an_exact_value_skips_pydantic(ok_type: Any, value: Any) -> None:
    written = written_of(value, ok_type)

    assert isinstance(written, core.EncodedText), f'{written!r}'
    assert written.unit_calls == 0
    assert written.decoded_text() == today(value, ok_type)[1]


@pytest.mark.parametrize(('ok_type', 'value'), OTHER_TYPES)
def test_a_subclass_or_a_wrong_type_goes_to_pydantic(ok_type: Any, value: Any) -> None:
    written = written_of(value, ok_type)

    assert ran_pydantic(written), f'{written!r}'
    assert_same_as_today(value, ok_type)


# ---- 5. A unit node keeps the read-back ----


UNIT_VALUES: Final[list[tuple[str, Any, Any]]] = [
    ('exclude', list[Excluded], [Excluded(a=1, b=5)]),
    ('field_serializer', list[Serialized], [Serialized(a=1)]),
    ('field_validator', list[Hooked], [Hooked(a=1)]),
    ('field_validator_reads_a_sibling', list[Sibling], [Sibling.model_construct(kind='x', a=-1)]),
    ('model_validator', list[Modeled], [Modeled(a=1)]),
    ('alias', list[Aliased], [Aliased(b=1)]),
    ('model_post_init', list[PostInit], [PostInit(a=1)]),
    ('dataclass_post_init', list[DataclassPostInit], [DataclassPostInit(x=1)]),
    ('init_false', list[NoInit], [NoInit(x=1)]),
    ('config_key_outside_the_allowlist', list[Stripped], [Stripped(a=' x ')]),
    ('returned_subclass', list[Row], [SubRow(a='x', c=1.0)]),
    ('decimal', list[decimal.Decimal], [decimal.Decimal('1.50')]),
    ('datetime', list[datetime.datetime], [datetime.datetime(2020, 1, 2, tzinfo=datetime.timezone.utc)]),
    ('uuid', list[uuid.UUID], [uuid.UUID(int=7)]),
    ('enum', list[Color], [Color.red]),
]


@pytest.mark.parametrize(
    ('ok_type', 'value'),
    [(ok_type, value) for _, ok_type, value in UNIT_VALUES],
    ids=[name for name, _, _ in UNIT_VALUES],
)
def test_a_unit_node_keeps_the_read_back(ok_type: Any, value: Any) -> None:
    written = written_of(value, ok_type)

    assert ran_pydantic(written), f'{written!r}'
    assert_same_as_today(value, ok_type)


def test_a_field_validator_that_reads_a_sibling_still_refuses_a_bad_value() -> None:
    sibling = Sibling.model_construct(kind='x', a=-1)

    outcome = outcome_of(list[Sibling], [sibling])

    assert outcome[:2] == ('error', SERIALIZATION_ERROR)


# ---- 6. A walkable record with a long string and a datetime ----


def test_a_record_with_a_long_string_and_a_datetime_serializes_the_datetime_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dumps: list[str] = []
    original = encode_plan_module._dump  # pyright: ignore[reportPrivateUsage]

    def counted(adapter: Any, value: Any, mode: Any, location: Any) -> Any:
        dumps.append(mode)
        return original(adapter, value, mode, location)

    monkeypatch.setattr(encode_plan_module, '_dump', counted)
    stamp = datetime.datetime(2020, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
    blob = 'x' * (32 << 20)
    record = StampedBlob(ts=stamp, blob=blob)

    written = written_of(record, StampedBlob)

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 1, 'the datetime is the one unit'
    assert dumps == ['json'], 'the datetime is serialized once, and the string is not'
    text = written.decoded_text()
    assert text.startswith(f'{ENVELOPE_HEAD}{{"ts":"2020-01-02T03:04:05Z","blob":"xxxx')
    assert text.endswith(f'xxxx"}}{ENVELOPE_TAIL}')
    assert len(text) == len(ENVELOPE_HEAD) + len('{"ts":"2020-01-02T03:04:05Z","blob":""}') + len(blob) + len(ENVELOPE_TAIL)


# ---- 7. Unions ----


@pytest.mark.parametrize(
    ('ok_type', 'value', 'text'),
    [
        (float | int, 1, '1'),
        (float | int, 1.0, '1.0'),
        (int | float, 1, '1'),
        (int | float, 1.0, '1.0'),
        (int | str | None, 'x', '"x"'),
        (int | str | None, None, 'null'),
        (bool | int, True, 'true'),
    ],
)
def test_scalar_unions_are_direct(ok_type: Any, value: Any, text: str) -> None:
    written = written_of(value, ok_type)

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 0
    assert written.decoded_text() == f'{ENVELOPE_HEAD}{text}{ENVELOPE_TAIL}'
    assert today(value, ok_type)[1] == written.decoded_text()


# ---- 8. JsonValue positions use the fence ----


@pytest.mark.parametrize(
    ('value', 'text'),
    [
        ({'a': Number.one}, '{"a":1}'),
        ({'a': Int2(7)}, '{"a":7}'),
        ({'a': Int2(2**70)}, '{"a":1180591620717411303424}'),
        ({'a': Float2(1.5)}, '{"a":1.5}'),
        ({'a': Str2('s')}, '{"a":"s"}'),
        ([Str2('k')], '["k"]'),
    ],
)
def test_json_value_positions_write_a_subclass_as_its_base_value(
    value: Any, text: str,
) -> None:
    written = written_of(value, JsonValue)

    assert text_of(written) == f'{ENVELOPE_HEAD}{text}{ENVELOPE_TAIL}'
    assert today(value, JsonValue) == ('text', text_of(written))


@pytest.mark.parametrize(
    'refused', [b'ab', decimal.Decimal('1.5'), (1, 2), {1, 2}],
    ids=['bytes', 'decimal', 'tuple', 'set'],
)
def test_json_value_positions_refuse_a_value_that_is_not_json(refused: Any) -> None:
    written = written_of({'a': refused}, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert written.reason == 'NOT_JSON_NATIVE'
    assert written.position == "$['a']"
    assert today({'a': refused}, JsonValue)[0] == 'refused'


@pytest.mark.parametrize('refused', [b'ab', decimal.Decimal('1.5')], ids=['bytes', 'decimal'])
def test_a_dataclass_field_named_with_an_underscore_applies_the_fence(
    refused: Any,
) -> None:
    written = written_of(WithHiddenJson(_v=refused), WithHiddenJson)

    assert isinstance(written, core.WalkRefused)
    assert written.reason == 'NOT_JSON_NATIVE'
    assert written.position == '$._v'
    assert today(WithHiddenJson(_v=refused), WithHiddenJson)[0] == 'refused'
    ok = written_of(WithHiddenJson(_v={'k': [1]}), WithHiddenJson)
    assert text_of(ok) == f'{ENVELOPE_HEAD}{{"_v":{{"k":[1]}}}}{ENVELOPE_TAIL}'


# ---- 9. Depth ----


def test_depth_200_is_written_and_depth_201_is_refused_with_the_depth_text() -> None:
    accepted = outcome_of(JsonValue, nested_lists(200))
    refused = outcome_of(JsonValue, nested_lists(201))

    assert accepted[0] == 'text'
    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert 'nested deeper than 200 levels' in refused[2]


def test_a_recursive_position_refuses_depth_201_with_the_depth_text() -> None:
    value = Tree(v=1)
    for _ in range(101):
        value = Tree(v=1, kids=[value])

    refused = outcome_of(Tree, value)

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert 'nested deeper than 200 levels' in refused[2]


# ---- 10. Engine keys ----


@pytest.mark.parametrize(
    'value',
    [
        {'__h_a': 1},
        {'a': [{'__horsies_x': 1}]},
        {'a': {'b': {'__builtin_task_code__': 1}}},
    ],
)
def test_engine_keys_are_refused_at_every_depth(value: Any) -> None:
    written = written_of(value, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert written.reason == 'RESERVED_KEY'
    assert today(value, JsonValue)[0] == 'refused'
    refused = outcome_of(JsonValue, value)
    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert 'reserved namespace' in refused[2]


def test_a_dataclass_field_named_as_an_engine_key_refuses_every_value() -> None:
    value = [EngineKey(1)]

    assert ran_pydantic(written_of(value, list[EngineKey])), 'the record is a unit'
    assert today(value, list[EngineKey])[0] == 'refused'
    assert outcome_of(list[EngineKey], value)[:2] == ('error', SERIALIZATION_ERROR)


# ---- 11. The entry read ----


ENTRY_HOOK_CALLS: list[int] = []
ENTRY_HOOK_DICT: dict[str, Any] = {}


class Echo(BaseModel):
    a: int

    @field_serializer('a')
    def dump_a(self, value: int) -> int:
        if not ENTRY_HOOK_CALLS:
            ENTRY_HOOK_CALLS.append(1)
            keys = list(ENTRY_HOOK_DICT)
            for key in keys:
                del ENTRY_HOOK_DICT[key]
            for number in range(2000):
                ENTRY_HOOK_DICT[f'grow{number}'] = Echo(a=-1)
            for number in range(2000):
                del ENTRY_HOOK_DICT[f'grow{number}']
            for key in reversed(keys):
                ENTRY_HOOK_DICT[key] = Echo(a=-1)
        return value


def test_a_hook_that_resizes_the_dict_between_the_read_and_the_walk_changes_nothing() -> None:
    ENTRY_HOOK_CALLS.clear()
    ENTRY_HOOK_DICT.clear()
    ENTRY_HOOK_DICT.update({f'k{number}': Echo(a=number) for number in range(5)})

    written = written_of(ENTRY_HOOK_DICT, dict[str, Echo])

    assert ENTRY_HOOK_CALLS == [1], 'the hook ran'
    expected = ','.join(f'"k{number}":{{"a":{number}}}' for number in range(5))
    assert text_of(written) == f'{ENVELOPE_HEAD}{{{expected}}}{ENVELOPE_TAIL}'


# ---- 12. Memory ----


def test_a_64_mib_result_holds_python_memory_of_one_block() -> None:
    """The encode makes no Python copy of the text: ``tracemalloc`` sees at
    most a few blocks. The Rust heap (the blocks, which total the text and one
    block) is gated by ``encode::tests::a_64_mib_result_peaks_at_the_text_and_one_block``."""
    text = 'x' * (64 << 20)
    plan = plan_of(str)
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        written = core.encode_ok_value(plan, text, NO_EXCLUDED_SPANS)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()

    assert isinstance(written, core.EncodedText)
    assert written.byte_count == len(ENVELOPE_HEAD) + 1 + len(text) + 1 + len(ENVELOPE_TAIL)
    assert written.block_count == -(-written.byte_count // BLOCK_BYTES)
    assert peak < 4 * BLOCK_BYTES, f'the encode held {peak} Python bytes'


# ---- 13. The bound of a frame body ----


def test_a_result_over_the_bound_stops_the_walk() -> None:
    big = 'x' * (MAX_BODY_BYTES + 1)
    assert isinstance(written_of(big, str), core.ResultOverBound)


def test_a_result_at_the_bound_is_written() -> None:
    head = len('{"__h_task_result__":true,"ok":"') + len('","err":null}')
    text = 'x' * (MAX_BODY_BYTES - head)

    written = written_of(text, str)

    assert isinstance(written, core.EncodedText)
    assert written.byte_count == MAX_BODY_BYTES


def test_the_over_bound_response_is_the_text_of_the_core() -> None:
    response = child_runner.over_bound_result('t', ResultSucceeded())

    assert response.envelope.text == core.result_over_bound_envelope_text('t')
    assert response.outcome == ResultFailed(SERIALIZATION_ERROR, NothingRaised())


def test_a_value_above_the_bound_stores_the_text_of_the_core() -> None:
    """The value is one byte over the bound (a 1 GiB string), so the walk
    stops at the real bound; no bound is lowered."""
    big = 'x' * (MAX_BODY_BYTES + 1)

    encoded = child_runner._one_pass_envelope(  # pyright: ignore[reportPrivateUsage]
        'app.tasks.work', str, big, Ok(big), NO_EXCLUDED_SPANS,
    )

    assert isinstance(encoded, child_runner.EncodedResult)
    assert encoded.envelope.text == core.result_over_bound_envelope_text('app.tasks.work')
    assert encoded.outcome == ResultFailed(SERIALIZATION_ERROR, NothingRaised())


# ---- 14. Tagged unions ----


def test_a_tagged_union_with_a_million_rows_is_walked_without_pydantic() -> None:
    row = Row.model_construct(a='x', b=1, c=1.5, d=None)
    value = RowUnion.model_construct(
        item=RowsA.model_construct(kind='a', rows=[row] * 1_000_000),
    )

    written = written_of(value, RowUnion)

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 0, 'pydantic was not called for the rows'
    one_row = '{"a":"x","b":1,"c":1.5,"d":null}'
    assert written.byte_count == len(
        f'{ENVELOPE_HEAD}{{"item":{{"kind":"a","rows":[]}}}}{ENVELOPE_TAIL}',
    ) + 1_000_000 * len(one_row) + 999_999


def test_a_tagged_union_gives_the_text_of_the_python_codec() -> None:
    value = RowUnion(item=RowsA(kind='a', rows=[Row(a='x', c=1.5)] * 3))
    written = written_of(value, RowUnion)

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 0
    assert written.decoded_text() == today(value, RowUnion)[1]


def test_an_instance_with_a_wrong_tag_is_a_unit_and_is_refused() -> None:
    wrong = Holder.model_construct(item=Alpha.model_construct(kind='b', v=1))

    written = written_of(wrong, Holder)

    assert ran_pydantic(written), f'{written!r}'
    assert today(wrong, Holder)[0] == 'refused'
    assert outcome_of(Holder, wrong)[:2] == ('error', SERIALIZATION_ERROR)


def test_a_tagged_union_with_a_callable_discriminator_is_a_unit() -> None:
    value = CallableUnion(item=Alpha(kind='a', v=1))

    written = written_of(value, CallableUnion)

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 1
    assert written.decoded_text() == today(value, CallableUnion)[1]


@dataclasses.dataclass
class DcA:
    kind: Literal['a']
    x: int


@dataclasses.dataclass
class DcB(DcA):
    kind: Literal['b']  # pyright: ignore[reportIncompatibleVariableOverride]


@dataclasses.dataclass
class DcC(DcA):
    kind: Literal['c']  # pyright: ignore[reportIncompatibleVariableOverride]
    y: int = 0


class BranchA(BaseModel):
    kind: Literal['a']
    x: int


class BranchB(BranchA):
    kind: Literal['b']  # pyright: ignore[reportIncompatibleVariableOverride]


class BranchC(BranchA):
    kind: Literal['c']  # pyright: ignore[reportIncompatibleVariableOverride]
    y: int = 0


DcUnion = Annotated[Union[DcA, DcB, DcC], Field(discriminator='kind')]
DcUnionReversed = Annotated[Union[DcC, DcB, DcA], Field(discriminator='kind')]
BranchUnion = Annotated[Union[BranchA, BranchB, BranchC], Field(discriminator='kind')]
BranchUnionReversed = Annotated[
    Union[BranchC, BranchB, BranchA], Field(discriminator='kind'),
]


@dataclasses.dataclass
class DcHolder:
    item: DcUnion


def _missing_kind_dataclass() -> DcA:
    value = DcA(kind='a', x=1)
    del value.kind
    return value


def _subclass_value_cases() -> list[tuple[str, Any, Any]]:
    """Values of unions whose variants subclass each other: the type of the
    union, and a value of a variant class with the tag of another variant,
    with an unknown tag, or with no tag."""
    cases: list[tuple[str, Any, Any]] = []
    for union in (DcUnion, DcUnionReversed):
        cases.extend([
            ('dc-child-with-parent-tag', union, DcB(kind='a', x=1)),  # pyright: ignore[reportArgumentType]
            ('dc-child-with-own-tag', union, DcB(kind='b', x=1)),
            ('dc-parent-with-own-tag', union, DcA(kind='a', x=1)),
            ('dc-parent-with-child-tag', union, DcA(kind='b', x=1)),  # pyright: ignore[reportArgumentType]
            ('dc-other-child-with-parent-tag', union, DcC(kind='a', x=1, y=2)),  # pyright: ignore[reportArgumentType]
            ('dc-other-child-with-own-tag', union, DcC(kind='c', x=1, y=2)),
            ('dc-unknown-tag', union, DcA(kind='z', x=1)),  # pyright: ignore[reportArgumentType]
            ('dc-missing-tag', union, _missing_kind_dataclass()),
        ])
    for union in (BranchUnion, BranchUnionReversed):
        cases.extend([
            ('model-child-with-parent-tag', union, BranchB.model_construct(kind='a', x=1)),
            ('model-child-with-own-tag', union, BranchB(kind='b', x=1)),
            ('model-parent-with-own-tag', union, BranchA(kind='a', x=1)),
            ('model-parent-with-child-tag', union, BranchA.model_construct(kind='b', x=1)),
            ('model-other-child-with-parent-tag', union, BranchC.model_construct(kind='a', x=1, y=2)),
            ('model-other-child-with-own-tag', union, BranchC(kind='c', x=1, y=2)),
            ('model-unknown-tag', union, BranchA.model_construct(kind='z', x=1)),
            ('model-missing-tag', union, BranchA.model_construct(x=1)),
        ])
    return cases


@pytest.mark.parametrize(
    ('label', 'union', 'value'),
    _subclass_value_cases(),
    ids=lambda case: case if isinstance(case, str) else '',
)
def test_a_union_of_variants_that_subclass_each_other_has_the_outcome_of_the_python_codec(
    label: str, union: Any, value: Any,
) -> None:
    """The variant is the one that the tag of the value names (as pydantic
    chooses it), not the class of the value: a value of a subclass with the
    tag of its parent is the parent's, as the Python codec takes it."""
    old = today(value, union)
    new = outcome_of(union, value)
    match old:
        case ('text', text):
            assert new == ('text', text, ''), f'{label} {new}'
        case ('refused', _):
            assert new[0] in ('error', 'raised'), f'{label} {new}'
            if new[0] == 'error':
                assert new[1] == SERIALIZATION_ERROR


def test_a_variant_that_subclasses_another_has_the_outcome_of_the_python_codec_in_a_field() -> None:
    value = DcHolder(item=DcB(kind='a', x=1))  # pyright: ignore[reportArgumentType]

    assert today(value, DcHolder)[0] == 'text'
    assert outcome_of(DcHolder, value) == ('text', today(value, DcHolder)[1], '')


def test_a_value_of_a_subclass_with_the_tag_of_its_parent_is_given_to_the_codec() -> None:
    value = DcB(kind='a', x=1)  # pyright: ignore[reportArgumentType]

    written = written_of(value, DcUnion)

    assert isinstance(written, core.EncodedText), f'{written!r}'
    assert written.unit_calls == 1
    assert written.decoded_text() == today(value, DcUnion)[1]
    assert '"kind":"a"' in written.decoded_text()


def test_a_value_of_a_variant_class_with_the_tag_of_that_variant_is_walked() -> None:
    for value, union in (
        (DcB(kind='b', x=1), DcUnion),
        (DcA(kind='a', x=1), DcUnionReversed),
        (BranchC(kind='c', x=1, y=2), BranchUnion),
    ):
        written = written_of(value, union)

        assert isinstance(written, core.EncodedText), f'{written!r}'
        assert written.unit_calls == 0
        assert written.decoded_text() == today(value, union)[1]


def test_a_tag_that_no_variant_holds_is_given_to_the_codec_and_refused() -> None:
    value = BranchA.model_construct(kind='z', x=1)

    written = written_of(value, BranchUnion)

    assert ran_pydantic(written), f'{written!r}'
    assert today(value, BranchUnion)[0] == 'refused'
    assert outcome_of(BranchUnion, value)[:2] == ('error', SERIALIZATION_ERROR)


def _union_with_choices_edited(edit: Callable[[dict[str, Any]], None]) -> Any:
    """A tagged union of ``DropA`` and ``DropB`` whose core schema has its
    ``choices`` edited by ``edit``."""
    def schema_of(source: Any, handler: Any) -> Any:
        schema = handler(source)
        union = schema['schema'] if schema['type'] == 'definitions' else schema
        edit(union['choices'])
        return schema
    return Annotated[
        Union[DropA, DropB], Field(discriminator='kind'),
        pydantic.GetPydanticSchema(schema_of),
    ]


def _drop_the_tag_extra(choices: dict[str, Any]) -> None:
    del choices['extra']


def _map_a_second_tag_to_the_variant_b(choices: dict[str, Any]) -> None:
    choices['zz'] = choices['b']


class DropA(BaseModel):
    kind: Literal['a', 'extra']
    x: int


class DropB(BaseModel):
    kind: Literal['b']
    x: int


def test_a_tagged_union_whose_tags_are_not_the_values_of_its_literal_is_a_unit() -> None:
    ok_type = list[_union_with_choices_edited(_drop_the_tag_extra)]
    value = [DropA.model_construct(kind='extra', x=1)]

    written = written_of(value, ok_type)

    assert today(value, ok_type)[0] == 'refused'
    assert ran_pydantic(written), f'{written!r}'
    assert outcome_of(ok_type, value)[:2] == ('error', SERIALIZATION_ERROR)


def test_a_tagged_union_with_a_tag_that_its_literal_does_not_hold_is_refused_as_the_python_codec_refuses_it() -> None:
    ok_type = list[_union_with_choices_edited(_map_a_second_tag_to_the_variant_b)]
    value = [DropB.model_construct(kind='zz', x=1)]

    assert today(value, ok_type)[0] == 'refused'
    assert outcome_of(ok_type, value)[:2] == ('error', SERIALIZATION_ERROR)


def test_a_tagged_union_whose_tags_are_the_values_of_its_literal_is_walked() -> None:
    ok_type = list[Annotated[Union[DropA, DropB], Field(discriminator='kind')]]
    value = [DropA(kind='extra', x=1), DropB(kind='b', x=2)]

    written = written_of(value, ok_type)

    assert isinstance(written, core.EncodedText), f'{written!r}'
    assert written.unit_calls == 0
    assert written.decoded_text() == today(value, ok_type)[1]


type RecursiveJsonDict = dict[str, tuple[JsonValue, RecursiveJsonDict]]


class SubclassedDict(dict[str, Any]):
    """Not an exact ``dict``: the walk gives it to the codec, and the fence
    of the codec descends it."""


def test_the_fence_ends_on_data_that_holds_itself_below_a_recursive_definition() -> None:
    cycle = SubclassedDict()
    cycle['next'] = (1, cycle)

    assert isinstance(encode_plan_of(RecursiveJsonDict), EncodePlanCompiled)
    assert today(cycle, RecursiveJsonDict)[0] == 'refused'
    outcome = outcome_of(RecursiveJsonDict, cycle)
    assert outcome[:2] == ('error', SERIALIZATION_ERROR), outcome


class TwiceHooked(BaseModel):
    first: Hooked
    second: Hooked
    anything: JsonValue


def test_a_unit_that_holds_no_json_value_does_not_refuse_a_plan_for_a_json_value_beside_it() -> None:
    value = TwiceHooked(first=Hooked(a=1), second=Hooked(a=2), anything={'k': [1]})

    assert isinstance(encode_plan_of(TwiceHooked), EncodePlanCompiled)
    assert outcome_of(TwiceHooked, value) == ('text', today(value, TwiceHooked)[1], '')


# ---- 15. A union shape that registration refuses ----


@pytest.mark.parametrize(
    ('ok_type', 'value'),
    [
        (list[Alpha | Beta], [Alpha(kind='a', v=1)]),
        (list[Row | dict[str, int]], [{'a': 1}]),
        (list[Literal['a'] | str], ['a', 'b']),
        (list[list[int] | tuple[int, ...]], [[1], (2,)]),
        (list[int | datetime.datetime], [1, datetime.datetime(2020, 1, 2, tzinfo=datetime.timezone.utc)]),
        (list[int | decimal.Decimal], [1, decimal.Decimal('1.5')]),
    ],
)
def test_a_union_shape_that_registration_refuses_is_a_unit(
    ok_type: Any, value: Any,
) -> None:
    compiled = compile_encode_plan(ok_type)

    assert isinstance(compiled, EncodePlanCompiled), 'the plan compiler does not assert'
    written = core.encode_ok_value(compiled.plan, value, NO_EXCLUDED_SPANS)
    assert ran_pydantic(written), f'{written!r}'
    assert_same_as_today(value, ok_type)


# ---- 16. Records that miss a field, and slotted records ----


def test_a_record_with_a_missing_required_field_is_refused_with_the_field_named() -> None:
    row = Row.model_construct(a='x')

    refused = outcome_of(list[Row], [row])

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert '$[0].c' in refused[2]


def test_a_record_after_del_of_a_field_is_refused_not_raised() -> None:
    row = Row(a='x', c=1.5)
    del row.c

    refused = outcome_of(list[Row], [row])

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert '$[0].c' in refused[2]


def test_a_slotted_dataclass_is_walked() -> None:
    value = [Slotted(x=1), Slotted(x=2, y=1.5)]

    written = written_of(value, list[Slotted])

    assert isinstance(written, core.EncodedText)
    assert written.unit_calls == 0
    assert written.decoded_text() == today(value, list[Slotted])[1]


def test_a_slotted_dataclass_after_del_of_a_slot_is_refused_not_raised() -> None:
    record = Slotted(x=1)
    del record.x

    refused = outcome_of(list[Slotted], [record])

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert '$[0].x' in refused[2]


def test_a_slotted_class_with_a_property_named_as_a_field_is_a_unit() -> None:
    """The plan reads a slot as the class gives it. A class that has a
    property where a slot was is a unit: the walk does not run the property,
    and the result is the answer of pydantic, which is the answer of the
    earlier path."""
    record = SlottedWithProperty(x=1)
    original = SlottedWithProperty.__dict__['x']
    SlottedWithProperty.x = property(_read_x)  # type: ignore[assignment, method-assign]
    SLOTTED_PROPERTY_READS.clear()
    try:
        written = written_of([record], list[SlottedWithProperty])
        expected = today([record], list[SlottedWithProperty])
    finally:
        SlottedWithProperty.x = original  # type: ignore[assignment, method-assign]

    assert ran_pydantic(written), f'{written!r}'
    assert expected[0] == 'refused'
    assert not isinstance(written, core.EncodedText)


# ---- 17. Long strings and entry vectors ----


def test_a_non_ascii_string_of_16_mib_keeps_no_utf8_copy_of_the_whole_string() -> None:
    text = 'é' * (8 << 20)
    plan = plan_of(str)
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        written = core.encode_ok_value(plan, text, NO_EXCLUDED_SPANS)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()

    assert isinstance(written, core.EncodedText)
    assert written.byte_count == len(ENVELOPE_HEAD) + 2 + 2 * len(text) + len(ENVELOPE_TAIL)
    assert peak < 4 * BLOCK_BYTES, (
        f'the peak was {peak} Python bytes; a UTF-8 copy of the whole string is '
        f'{2 * len(text)} bytes'
    )


# ---- The refusal text and the absence of a replay ----


def test_a_refusal_names_the_first_position_that_fails() -> None:
    rows = [Row(a='x', c=1.5), Row(a='y', c=2.5), Row.model_construct(a='z', b=1, c=float('nan'))]

    refused = outcome_of(list[Row], rows)

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert refused[2].startswith("encode_task_result failed for 'task': result value at $[2].c: ")
    assert 'non-RFC-8259 float' in refused[2]


def test_a_refusal_names_a_dict_key_by_its_first_characters() -> None:
    key = 'k' * 100

    refused = outcome_of(dict[str, JsonValue], {key: [1, b'x']})

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert f"$['{'k' * 40}...'][1]" in refused[2]
    assert key not in refused[2]


def test_a_unit_that_raises_is_named_by_its_position() -> None:
    wrong = Holder.model_construct(item=Alpha.model_construct(kind='b', v=1))

    refused = outcome_of(list[Holder], [wrong])

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert 'result value at $[0].item: ' in refused[2]


SERIALIZER_CALLS: list[int] = []


class Counting(BaseModel):
    a: float

    @field_serializer('a')
    def count(self, value: float) -> float:
        SERIALIZER_CALLS.append(1)
        return value


class Wrap(BaseModel):
    first: Counting
    bad: float


def test_a_refused_value_does_not_run_the_earlier_path() -> None:
    """The earlier path (``encode_returned_result``) dumps the whole value, so
    it runs the serializer of a record again. A refusal of the walk is the
    answer: the task code of a value runs once."""
    SERIALIZER_CALLS.clear()
    value = Wrap.model_construct(first=Counting(a=1.0), bad=float('nan'))

    refused = outcome_of(Wrap, value)

    assert refused[:2] == ('error', SERIALIZATION_ERROR)
    assert len(SERIALIZER_CALLS) == 1, f'the serializer ran {len(SERIALIZER_CALLS)} times'


def test_a_type_with_no_plan_keeps_the_earlier_path() -> None:
    assert isinstance(encode_plan_of(decimal.Decimal), NoEncodePlan)
    assert outcome_of(decimal.Decimal, decimal.Decimal('1.5'))[0] == 'text'


# ---- Other guards ----


def test_a_lone_surrogate_is_refused_not_written() -> None:
    written = written_of('\ud800', str)

    assert isinstance(written, core.WalkRefused)
    assert written.reason == 'LONE_SURROGATE'
    assert written.position == '$'


def test_a_wrong_tag_is_not_written_by_the_walk() -> None:
    wrong = Holder.model_construct(item=Alpha.model_construct(kind='b', v=1))

    assert not isinstance(written_of(wrong, Holder), core.EncodedText)


def test_the_task_result_frame_takes_an_encoded_text() -> None:
    written = written_of(7, int)
    assert isinstance(written, core.EncodedText)

    core.TaskResult(envelope=written)

    with pytest.raises(TypeError):
        core.TaskResult(envelope=7)  # pyright: ignore[reportArgumentType]


@pytest.mark.parametrize('extra_bytes', [0, 1, 3 * BLOCK_BYTES])
def test_a_frame_from_blocks_is_written_with_the_bytes_of_a_frame_from_a_str(
    extra_bytes: int,
) -> None:
    """The blocks go to the channel in order, with no join. The text holds a
    character of two bytes that a block edge cuts in two."""
    text = 'a' + 'é' * ((3 * BLOCK_BYTES + extra_bytes) // 2)
    written = written_of(text, str)
    assert isinstance(written, core.EncodedText)
    assert written.block_count >= 3
    blocks_frame = SharedResultFrame(
        dispatch=3,
        task_id=uuid.UUID(int=3),
        end=ResultEnvelope(written),
        started=StartReported(STARTED_AT),
        rss=RssMb(1.0),
    )
    text_frame = SharedResultFrame(
        dispatch=3,
        task_id=uuid.UUID(int=3),
        end=ResultEnvelope(written.decoded_text()),
        started=StartReported(STARTED_AT),
        rss=RssMb(1.0),
    )
    expected = encode_child_frame(text_frame)
    here, there = socket.socketpair()
    received: list[bytes] = []

    def read() -> None:
        while True:
            part = there.recv(1 << 20)
            if not part:
                return
            received.append(part)

    reader = threading.Thread(target=read, name='test-peer-reader')
    reader.start()
    try:
        write_child_frame(here, blocks_frame)
        here.shutdown(socket.SHUT_WR)
        reader.join()
    finally:
        here.close()
        there.close()

    assert b''.join(received) == expected
    assert encode_child_frame(blocks_frame) == expected


# ---- Round 3: positions of JsonValue under a node that is not exact ----


class KeyEnum(enum.StrEnum):
    A = 'a'


class RecJson(BaseModel):
    v: JsonValue
    n: int = 0


class SubRecJson(RecJson):
    def label(self) -> str:
        return 'sub'


class OptionalRecJson(BaseModel):
    v: Optional[JsonValue] = None


class SubOptionalRecJson(OptionalRecJson):
    def label(self) -> str:
        return 'sub'


@dataclasses.dataclass
class DcJson:
    v: JsonValue


class SubDcJson(DcJson):
    def label(self) -> str:
        return 'sub'


class BranchJsonA(BaseModel):
    kind: Literal['a']
    v: JsonValue


class SubBranchJsonA(BranchJsonA):
    def label(self) -> str:
        return 'sub'


class BranchJsonB(BaseModel):
    kind: Literal['b']
    w: int


class HolderJson(BaseModel):
    item: Annotated[Union[BranchJsonA, BranchJsonB], Field(discriminator='kind')]


class TreeJson(BaseModel):
    v: JsonValue
    kids: list['TreeJson'] = []


TreeJson.model_rebuild()


class SubTreeJson(TreeJson):
    def label(self) -> str:
        return 'sub'


JSON_VALUE_SUBTYPE_VALUES: Final[list[tuple[Any, Any]]] = [
    (dict[str, JsonValue], {KeyEnum.A: 1}),
    (dict[str, JsonValue], {Str2('k'): [1, {'x': None}]}),
    (dict[str, tuple[int, JsonValue]], {KeyEnum.A: (1, [2])}),
    (list[JsonValue], List2([1, 2])),
    (dict[str, JsonValue], Dict2(a=1)),
    (RecJson, SubRecJson(v={'a': [1]})),
    (list[RecJson], [SubRecJson(v=1), RecJson(v=2)]),
    (OptionalRecJson, SubOptionalRecJson(v=[1])),
    (DcJson, SubDcJson(v={'a': 1})),
    (HolderJson, HolderJson(item=SubBranchJsonA(kind='a', v=[1]))),
    (TreeJson, SubTreeJson(v=1, kids=[TreeJson(v=2)])),
    (Optional[dict[str, JsonValue]], Dict2(a=[1])),
]

JSON_VALUE_SUBTYPE_REFUSED: Final[list[tuple[Any, Any]]] = [
    (dict[str, JsonValue], Dict2(a=b'x')),
    (list[JsonValue], List2([decimal.Decimal('1.5')])),
    (RecJson, SubRecJson.model_construct(v=b'x', n=0)),
    (DcJson, SubDcJson(v=(1, 2))),
]


@pytest.mark.parametrize(('ok_type', 'value'), JSON_VALUE_SUBTYPE_VALUES)
def test_a_subtype_value_of_a_json_value_type_has_the_text_of_the_python_codec(
    ok_type: Any, value: Any,
) -> None:
    old = today(value, ok_type)
    assert old[0] == 'text', f'the Python codec refuses {value!r:.80}: {old}'

    assert outcome_of(ok_type, value) == ('text', old[1], '')


@pytest.mark.parametrize(('ok_type', 'value'), JSON_VALUE_SUBTYPE_REFUSED)
def test_a_subtype_value_that_the_fence_refuses_is_refused_as_before(
    ok_type: Any, value: Any,
) -> None:
    assert today(value, ok_type)[0] == 'refused'

    refused = outcome_of(ok_type, value)

    assert refused[:2] == ('error', SERIALIZATION_ERROR), refused
    assert 'non-JSON-native' in refused[2] or 'JsonValue' in refused[2], refused


def recorded_nodes(monkeypatch: pytest.MonkeyPatch, ok_type: Any) -> list[Any]:
    """The nodes that ``compile_encode_plan`` hands to the core for ``ok_type``."""
    seen: list[Any] = []
    build = core.build_encode_plan

    def capture(nodes: Any, root: int) -> Any:
        seen.extend(nodes)
        return build(nodes, root)

    monkeypatch.setattr(core, 'build_encode_plan', capture)
    compile_encode_plan(ok_type)
    return seen


def test_no_compiled_plan_has_a_node_that_needs_a_codec_and_has_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    types_to_compile = {repr(ok_type): ok_type for ok_type, _ in [
        *CORPUS, *JSON_VALUE_SUBTYPE_VALUES, *JSON_VALUE_SUBTYPE_REFUSED,
    ]}
    nodes: list[Any] = []
    for ok_type in types_to_compile.values():
        nodes += recorded_nodes(monkeypatch, ok_type)

    assert len(nodes) > 100
    without_codec = [kind for kind, _args, codec in nodes if codec is None]
    assert set(without_codec) <= {'json_value'}, without_codec
    assert 'json_value' in without_codec


def test_a_plan_description_with_a_node_without_a_codec_is_refused() -> None:
    with pytest.raises(ValueError, match='has no codec'):
        core.build_encode_plan([('str', (), None)], 0)


# ---- Round 3: no task code inside an excluded span ----


class RecordingSpans:
    """``ExcludedSpans`` that counts the spans that are open."""

    def __init__(self) -> None:
        self.open = 0
        self.opened = 0

    @contextlib.contextmanager
    def excluded(self) -> Any:
        self.open += 1
        self.opened += 1
        try:
            yield
        finally:
            self.open -= 1


SPANS_OPEN_AT_SERIALIZER: list[int] = []
SERIALIZER_SPANS: list[RecordingSpans] = []


class WithReplacementKey(BaseModel):
    a: dict[str, int]

    @field_serializer('a')
    def dump_with_replacement_key(self, value: dict[str, int]) -> dict[str, int]:
        SPANS_OPEN_AT_SERIALIZER.append(SERIALIZER_SPANS[-1].open)
        return {'\ufffd': 1}


def test_a_serializer_runs_outside_the_excluded_span_when_a_key_holds_u_fffd() -> None:
    spans = RecordingSpans()
    SERIALIZER_SPANS.append(spans)
    SPANS_OPEN_AT_SERIALIZER.clear()

    written = core.encode_ok_value(
        plan_of(list[WithReplacementKey]),
        [WithReplacementKey(a={'x': 1})],
        spans,
    )

    assert isinstance(written, (core.EncodedText, core.UnitRaised)), f'{written!r}'
    assert len(SPANS_OPEN_AT_SERIALIZER) >= 2, 'the second dump ran'
    assert SPANS_OPEN_AT_SERIALIZER == [0] * len(SPANS_OPEN_AT_SERIALIZER)
    assert spans.opened > 0
    assert spans.open == 0


# ---- Round 3: the text of a position is bounded ----


MAX_POSITION_CHARS: Final = 256
MAX_SEGMENT_CHARS: Final = 40
CUT_MARKER: Final = '...'


def nested_keys(keys: list[str], leaf: Any) -> Any:
    value = leaf
    for key in reversed(keys):
        value = {key: value}
    return value


def test_a_position_over_the_total_bound_keeps_the_start_mark_and_the_last_step() -> None:
    keys = [f'{number:0>40}' for number in range(150)]
    value = nested_keys(keys, {'price': b'x'})

    written = written_of(value, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert len(written.position) <= MAX_POSITION_CHARS
    assert written.position.startswith(f'${CUT_MARKER}[')
    assert written.position.endswith("['price']")
    assert 'price' in walk_refusal_text(written)


def test_a_position_at_the_total_bound_is_written_whole() -> None:
    keys = ['k'] * ((MAX_POSITION_CHARS - 1 - len("['x']")) // len("['k']"))
    value = nested_keys(keys, {'x': b'x'})

    written = written_of(value, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert CUT_MARKER not in written.position
    assert written.position == '$' + "['k']" * len(keys) + "['x']"
    assert len(written.position) <= MAX_POSITION_CHARS


def test_a_key_over_the_segment_bound_is_cut_with_the_marker() -> None:
    key = 'k' * (MAX_SEGMENT_CHARS + 1)

    written = written_of({key: b'x'}, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert written.position == f"$['{'k' * MAX_SEGMENT_CHARS}{CUT_MARKER}']"


def test_a_key_at_the_segment_bound_is_not_cut() -> None:
    key = 'k' * MAX_SEGMENT_CHARS

    written = written_of({key: b'x'}, JsonValue)

    assert isinstance(written, core.WalkRefused)
    assert written.position == f"$['{key}']"


def test_a_field_name_over_the_segment_bound_is_cut_with_the_marker() -> None:
    name = 'f' * 500
    model = pydantic.create_model('LongNamed', **{name: (JsonValue, ...)})
    value = model.model_construct(**{name: b'x'})

    written = written_of(value, model)

    assert isinstance(written, core.WalkRefused)
    assert written.position == f'$.{"f" * MAX_SEGMENT_CHARS}{CUT_MARKER}'


def test_a_refusal_text_that_fits_names_every_field_on_the_path() -> None:
    rows = [Row(a='x', c=1.5), Row.model_construct(a='z', b=1, c=float('nan'))]

    written = written_of(rows, list[Row])

    assert isinstance(written, core.WalkRefused)
    assert written.position == '$[1].c'


# ---- Round 3: the chunk edge of a wide string ----


WIDE_CHUNK_CHARS: Final = BLOCK_BYTES // 4


@pytest.mark.parametrize('character', ['é', '€', '\u2028', '😀'], ids=['2b', '3b', 'ls', '4b'])
@pytest.mark.parametrize('offset', [-1, 0, 1])
def test_a_wide_string_with_a_character_at_the_chunk_edge_has_the_text_of_the_python_codec(
    character: str, offset: int,
) -> None:
    text = 'a' * (WIDE_CHUNK_CHARS + offset) + character * 3 + 'b' * 5

    written = written_of(text, str)

    assert text_of(written) == today(text, str)[1]


class IsAsciiSubclass(str):
    isascii_calls: list[int] = []

    def isascii(self) -> bool:
        IsAsciiSubclass.isascii_calls.append(1)
        return True


def test_a_str_subclass_cannot_run_its_own_isascii_in_the_walk() -> None:
    IsAsciiSubclass.isascii_calls.clear()
    text = IsAsciiSubclass('é' * (WIDE_CHUNK_CHARS + 1))

    written = written_of(text, JsonValue)

    assert text_of(written) == today(text, JsonValue)[1]
    assert IsAsciiSubclass.isascii_calls == []


# ---- Round 3b: a record that repeats its own class, with a JsonValue field ----


class RepeatingModel(BaseModel):
    v: JsonValue
    kid: Optional['RepeatingModel'] = None


RepeatingModel.model_rebuild()


@dataclasses.dataclass
class RepeatingDataclass:
    v: JsonValue
    kid: Optional['RepeatingDataclass'] = None


def repeating_chain(cls: Any, bad_level: int, bad: Any) -> Any:
    """Three records of ``cls`` nested in each other; level 1 is the outer
    one. The ``v`` of ``bad_level`` holds ``bad``, the others hold 1."""
    node = None
    for level in (3, 2, 1):
        held = bad if level == bad_level else 1
        node = (
            cls.model_construct(v=held, kid=node)
            if issubclass(cls, BaseModel)
            else cls(v=held, kid=node)
        )
    return node


REPEATING_BAD_VALUES: Final[dict[str, Any]] = {
    'bytes': b'x',
    'decimal': decimal.Decimal('1.5'),
    'tuple': (1, 2),
    'int_key': {1: 2},
    'set': {1},
}


@pytest.mark.parametrize('bad_level', [1, 2, 3])
@pytest.mark.parametrize('bad_name', list(REPEATING_BAD_VALUES))
@pytest.mark.parametrize('cls', [RepeatingModel, RepeatingDataclass])
def test_a_json_value_that_the_fence_refuses_is_refused_at_every_depth_of_a_repeating_record(
    cls: Any, bad_name: str, bad_level: int,
) -> None:
    value = repeating_chain(cls, bad_level, REPEATING_BAD_VALUES[bad_name])

    assert today(value, cls)[0] == 'refused'
    refused = outcome_of(cls, value)
    assert refused[:2] == ('error', SERIALIZATION_ERROR), refused
    expected = '$' + '.kid' * (bad_level - 1) + '.v'
    assert f'result value at {expected}: ' in refused[2], refused


@pytest.mark.parametrize('cls', [RepeatingModel, RepeatingDataclass])
def test_a_repeating_record_with_json_values_has_the_text_of_the_python_codec(
    cls: Any,
) -> None:
    value = repeating_chain(cls, 0, None)

    assert outcome_of(cls, value) == ('text', today(value, cls)[1], '')


# ---- Round 3b: a key or a field name is escaped in the position text ----


def test_a_key_in_a_position_is_escaped_and_counted_after_the_escapes() -> None:
    awkward = 'a"b\\c\nd\x00e\'f'
    escaped = written_of({awkward: b'x'}, JsonValue)
    expanding = written_of({'\n' * 30: b'x'}, JsonValue)

    assert isinstance(escaped, core.WalkRefused)
    assert escaped.position == "$['a\\\"b\\\\c\\nd\\u0000e\\u0027f']"
    assert isinstance(expanding, core.WalkRefused)
    assert expanding.position == "$['" + '\\n' * 20 + CUT_MARKER + "']"
