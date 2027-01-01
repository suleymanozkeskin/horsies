"""The static fields of a graph node input are encoded once: the wire JSON is the same as the one of the former three
walks (an encode, a read back and an encode of each field), and a field that cannot cross the wire is still named."""

from __future__ import annotations

import datetime
import decimal
import enum
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pytest

import perennial
import perennial.core.graph as graph_mod
from perennial import AllOf, GraphBuilder, GraphEnd
from perennial._outcomes import Err, Ok
from perennial.core.bridge_dict import BridgeDict
from perennial.core.codec_failures import BytesNotJson, EncodeFailure
from perennial.core.graph import GraphBuildState

_Q = perennial.Queue('gie_main', priority=1)


class _Colour(enum.StrEnum):
    RED = 'red'


class _Size(enum.IntEnum):
    LARGE = 3


@dataclass(frozen=True)
class _Inner:
    name: str
    amount: decimal.Decimal


@dataclass(frozen=True)
class _Fields:
    count: int
    label: str
    parts: list[int]


@perennial.task(
    'gie_step',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=datetime.timedelta(seconds=1),
    timeout=datetime.timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _gie_step(attempt: perennial.AsyncAttempt, data: _Fields) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(data.count)


@perennial.graph(
    'gie_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_Q,
    deadline=perennial.RunDeadline.after(datetime.timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
    check_inputs=(_Fields(count=1, label='a', parts=[1]),),
)
def _gie_graph(g: GraphBuilder, data: _Fields) -> GraphEnd[int]:
    node = g.task('n', _gie_step, data)
    return g.end(output=node, completes_when=AllOf(node))


def _former_static_json(fields: BridgeDict) -> str:
    """The wire JSON of the static fields as the builder made it before: each field encoded and read back, then the
    dict of the read values encoded."""
    # SAFETY: the test calls the private helpers of the graph builder to make the former JSON; no public name does this.
    native = {name: graph_mod._native_or_defect(value, name) for name, value in fields.items()}  # pyright: ignore[reportPrivateUsage]
    # SAFETY: as above, the private encode helper of the graph builder.
    return graph_mod._encoded_or_defect(native, 'the input').decode('utf-8')  # pyright: ignore[reportPrivateUsage]


def _nested_lists(depth: int) -> list[object]:
    """A list inside a list, `depth` times."""
    value: list[object] = []
    for _ in range(depth):
        value = [value]
    return value


# SAFETY: the values are of many types on purpose; each one is only encoded and compared.
_VALUES: list[tuple[str, Any]] = [
    ('int', 7),
    ('negative int', -12),
    ('big int', 2**70),
    ('float', 0.1),
    ('large float', 1e300),
    ('decimal with a trailing zero', decimal.Decimal('1.10')),
    ('decimal of an integer', decimal.Decimal('100')),
    ('aware datetime', datetime.datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=datetime.UTC)),
    ('date', datetime.date(2026, 1, 2)),
    ('uuid', uuid.UUID(int=5)),
    ('text past ASCII', 'é 𝄞 "quoted" \\ back'),
    ('bool', True),
    ('none', None),
    ('list', [1, 'a', None]),
    ('tuple', (1, 2)),
    ('dict', {'b': 1, 'a': 2}),
    ('nested dataclass', _Inner(name='n', amount=decimal.Decimal('2.50'))),
    ('str enum', _Colour.RED),
    ('int enum', _Size.LARGE),
    ('bytes', b'\x00\x01'),
    ('an integer past the digit limit of Python', 10**5000),
    ('a nesting past the depth bound', _nested_lists(305)),
    ('a value of no wire form', object()),
]


def _json_or_defect(make: Callable[[BridgeDict], str], fields: BridgeDict) -> str:
    """The JSON of `make(fields)`, or the text of the defect that it raises."""
    try:
        return make(fields)
    except perennial.PerennialDefect as defect:
        return f'defect: {defect}'


@pytest.mark.parametrize(('kind', 'value'), _VALUES, ids=[kind for kind, _ in _VALUES])
# SAFETY: `value` is one of `_VALUES`, of many types on purpose; it is only encoded and compared.
def test_static_fields_have_the_json_of_the_former_three_walks(kind: str, value: Any) -> None:
    fields: BridgeDict = {'first': 1, 'value': value, 'last': 'z'}
    former = _json_or_defect(_former_static_json, fields)
    # SAFETY: the test reads the private one-encode helper of the graph builder; no public name gives the static JSON.
    now = _json_or_defect(graph_mod._static_fields_json, fields)  # pyright: ignore[reportPrivateUsage]
    assert now == former, f'{kind}: {now!r} != {former!r}'


def test_a_node_input_of_three_fields_is_encoded_once_and_never_read_back(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {'encode': 0, 'read back': 0}
    encode_value = graph_mod.encode_value
    parse_json_bytes = graph_mod.parse_json_bytes

    # SAFETY: the spy takes what the builder gives `encode_value`, a user value of any type, and passes it on unchanged.
    def counted_encode(value: object) -> Ok[bytes] | Err[EncodeFailure]:
        calls['encode'] += 1
        return encode_value(value)

    # SAFETY: the spy returns what `parse_json_bytes` returns, unchanged.
    def counted_parse(raw: bytes) -> Ok[object] | Err[BytesNotJson]:
        calls['read back'] += 1
        return parse_json_bytes(raw)

    monkeypatch.setattr(graph_mod, 'encode_value', counted_encode)
    monkeypatch.setattr(graph_mod, 'parse_json_bytes', counted_parse)
    state = GraphBuildState()
    # SAFETY: the test runs the private `_builder` of the graph with a fresh build state, as test_graph_builder.py does.
    end = _gie_graph._builder(GraphBuilder(state), _Fields(count=3, label='b', parts=[1, 2, 3]))  # pyright: ignore[reportPrivateUsage]
    _ = state.to_blueprint_json(end)
    assert calls == {'encode': 1, 'read back': 0}, calls


def test_a_field_that_cannot_cross_the_wire_is_named_in_the_defect() -> None:
    fields: BridgeDict = {'first': 1, 'broken': object()}
    with pytest.raises(perennial.PerennialDefect, match="the input field 'broken' of a node cannot be encoded"):
        # SAFETY: the private one-encode helper of the graph builder, with a field that cannot cross the wire.
        graph_mod._static_fields_json(fields)  # pyright: ignore[reportPrivateUsage]
