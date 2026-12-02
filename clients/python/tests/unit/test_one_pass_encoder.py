"""The one-pass encoder of the ok value of a result (``core.encode_ok_value``).

Every value the encoder writes has the stored text of the Python codec
(``encode_returned_result`` then ``dumps_json``). Every value the Python codec
refuses is refused by the encoder as ``WalkRefused`` (the caller then replays
the Python codec, which gives the refusal) or by the same error class.
"""

from __future__ import annotations

import dataclasses
import datetime
import enum
import random
import sys
from typing import Annotated, Any, Final, Literal, Optional, Union

import pytest
from pydantic import BaseModel, Field, field_validator

from horsies import _core as core
from horsies.core.codec import typed
from horsies.core.codec.encode_plan import (
    EncodePlanCompiled,
    NoEncodePlan,
    encode_plan_of,
)
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS
from horsies.core.codec.json_io import dumps_json
from horsies.core.codec.json_value import JsonValue
from horsies.core.types.result import Ok

SEED: Final = 20261202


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


@dataclasses.dataclass
class Plain:
    x: int
    _hidden: str = 'a'


@dataclasses.dataclass(slots=True)
class Slotted:
    x: int
    y: Optional[float] = None


class Alpha(BaseModel):
    kind: Literal['a']
    v: int


class Beta(BaseModel):
    kind: Literal['b']
    w: str


class Holder(BaseModel):
    item: Annotated[Union[Alpha, Beta], Field(discriminator='kind')]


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


class Tree(BaseModel):
    v: int
    kids: list['Tree'] = []


Tree.model_rebuild()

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
    '', 'a', 'é', '€', '😀', '\x7f', ' ', ' ', '\x00', '\x1f',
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


def one_pass(value: Any, ok_type: Any) -> tuple[str, str]:
    """The outcome of the encoder: text, a walk refusal (the Python codec
    runs on the value), or the refusal class of a codec."""
    compiled = encode_plan_of(ok_type)
    assert isinstance(compiled, EncodePlanCompiled)
    try:
        written = core.encode_ok_value(compiled.plan, value, NO_EXCLUDED_SPANS)
    except Exception as exc:
        return ('refused', type(exc).__name__)
    match written:
        case core.EncodedText():
            return ('text', written.decoded_text())
        case core.WalkRefused():
            return ('walk_refused', written.reason)
        case core.ResultOverBound():
            return ('over_bound', '')
    raise AssertionError(f'unexpected {written!r}')


def assert_same_as_today(value: Any, ok_type: Any) -> None:
    if isinstance(encode_plan_of(ok_type), NoEncodePlan):
        return
    old = today(value, ok_type)
    new = one_pass(value, ok_type)
    match new:
        case ('walk_refused', _):
            return
        case _:
            assert new == old, f'{ok_type!r} {value!r:.120}'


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


@pytest.mark.parametrize(('ok_type', 'value'), corpus())
def test_text_is_the_text_of_the_python_codec(ok_type: Any, value: Any) -> None:
    assert_same_as_today(value, ok_type)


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


def test_a_lone_surrogate_is_refused_not_written() -> None:
    assert one_pass('\ud800', str)[0] != 'text'


def test_a_wrong_tag_is_not_written_by_the_walk() -> None:
    wrong = Holder.model_construct(item=Alpha.model_construct(kind='b', v=1))
    assert one_pass(wrong, Holder) == today(wrong, Holder) or one_pass(wrong, Holder)[0] == 'walk_refused'


def test_a_result_over_the_bound_stops_the_walk() -> None:
    from horsies.core.worker.child_frames import MAX_BODY_BYTES

    big = 'x' * (MAX_BODY_BYTES + 1)
    assert one_pass(big, str)[0] == 'over_bound'


def test_a_result_at_the_bound_is_written() -> None:
    from horsies.core.worker.child_frames import MAX_BODY_BYTES

    head = len('{"__h_task_result__":true,"ok":"') + len('","err":null}')
    text = 'x' * (MAX_BODY_BYTES - head)
    compiled = encode_plan_of(str)
    assert isinstance(compiled, EncodePlanCompiled)
    written = core.encode_ok_value(compiled.plan, text, NO_EXCLUDED_SPANS)
    assert isinstance(written, core.EncodedText)
    assert written.byte_count == MAX_BODY_BYTES


def test_the_over_bound_response_names_the_bound() -> None:
    from horsies.core.worker.child_frames import MAX_BODY_BYTES
    from horsies.core.worker.child_runner import _result_over_bound_response

    response = _result_over_bound_response('t')
    assert isinstance(response.envelope.text, str)
    assert f'"result_bytes_above":{MAX_BODY_BYTES}' in response.envelope.text
    assert 'WORKER_SERIALIZATION_ERROR' in response.envelope.text


def test_the_task_result_frame_takes_an_encoded_text() -> None:
    compiled = encode_plan_of(int)
    assert isinstance(compiled, EncodePlanCompiled)
    written = core.encode_ok_value(compiled.plan, 7, NO_EXCLUDED_SPANS)
    assert isinstance(written, core.EncodedText)
    core.TaskResult(envelope=written)
    with pytest.raises(TypeError):
        core.TaskResult(envelope=7)  # pyright: ignore[reportArgumentType]


def test_a_long_non_ascii_string_keeps_no_utf8_copy() -> None:
    text = 'é' * 600_000
    before = sys.getsizeof(text)
    compiled = encode_plan_of(str)
    assert isinstance(compiled, EncodePlanCompiled)
    written = core.encode_ok_value(compiled.plan, text, NO_EXCLUDED_SPANS)
    assert isinstance(written, core.EncodedText)
    assert sys.getsizeof(text) == before
