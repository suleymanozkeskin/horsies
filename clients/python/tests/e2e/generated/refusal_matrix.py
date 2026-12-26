"""The generated values of the type contract and the refusal each boundary gives.

Each `ValueKind` holds generated valid values and two groups of nearby invalid values:

- `unencodable`: a value that cannot cross the wire (the encoder refuses it).
- `misfit`: a value that encodes as JSON but does not read back as the declared type.

The boundaries are: definition (`check` and `create` of a type and a schedule input), send
(`app.send`), graph binding (a check input and a static node input), return (a task output),
read (a stored input and `app.input`) and deploy (`ops.check_live` against a stored outcome or
stored schedule input). Every expected code is a name of the model catalog at
`spec/model/catalog.toml`; the test of this module checks that every code it names is there.
"""

from __future__ import annotations

import dataclasses
import decimal
import enum
import tomllib
import uuid
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, ClassVar, Final, cast


class Color(enum.Enum):
    RED = 'red'


@dataclasses.dataclass(frozen=True, slots=True)
class Record:
    x: int
    name: str


@dataclasses.dataclass
class ExtraRecord:
    x: int
    name: str
    extra: ClassVar[int]


@dataclasses.dataclass(frozen=True, slots=True)
class Selector:
    n: int


def _cycle() -> list[object]:
    loop: list[object] = []
    loop.append(loop)
    return loop


def _extra_record() -> ExtraRecord:
    record = ExtraRecord(x=1, name='a')
    record.extra = 2  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: the object gains an attribute that its dataclass does not declare; the encoder must refuse it
    return record


@dataclasses.dataclass(frozen=True, slots=True)
class InvalidSample:
    label: str
    value: object


@dataclasses.dataclass(frozen=True, slots=True)
class ValueKind:
    name: str
    python_type: object
    valid: tuple[object, ...]
    unencodable: tuple[InvalidSample, ...]
    misfits: tuple[InvalidSample, ...]

    def deploy_rejecting_type(self) -> object:
        """A declared type that rejects the stored form of the first valid value of this kind."""
        stored_json_is_text_or_null = isinstance(
            self.valid[0], (str, bytes, datetime, date, time, decimal.Decimal, uuid.UUID, enum.Enum, type(None))
        )
        return int if stored_json_is_text_or_null else str


KINDS: Final[tuple[ValueKind, ...]] = (
    ValueKind(
        name='none',
        python_type=type(None),
        valid=(None,),
        unencodable=(),
        misfits=(InvalidSample('zero', 0), InvalidSample('empty-text', '')),
    ),
    ValueKind(
        name='bool',
        python_type=bool,
        valid=(False, True),
        unencodable=(),
        misfits=(InvalidSample('int-zero', 0), InvalidSample('text-true', 'true')),
    ),
    ValueKind(
        name='int',
        python_type=int,
        valid=(0, 9_007_199_254_740_991),
        unencodable=(InvalidSample('integer-of-4301-digits', 10**4300),),
        misfits=(InvalidSample('float', 1.5), InvalidSample('text', '7'), InvalidSample('bool', True)),
    ),
    ValueKind(
        name='float',
        python_type=float,
        valid=(1.5, -2.25),
        unencodable=(InvalidSample('nan', float('nan')), InvalidSample('infinity', float('inf'))),
        misfits=(InvalidSample('text', '1.5'), InvalidSample('bool', True)),
    ),
    ValueKind(
        name='text',
        python_type=str,
        valid=('', 'héllo 😀'),
        unencodable=(InvalidSample('lone-surrogate', '\ud800'),),
        misfits=(InvalidSample('int', 7), InvalidSample('bool', False)),
    ),
    ValueKind(
        name='bytes',
        python_type=bytes,
        valid=(b'', b'\x00\xff'),
        unencodable=(InvalidSample('bytearray', bytearray(b'x')),),
        misfits=(InvalidSample('not-base64-text', 'abc'), InvalidSample('int', 5)),
    ),
    ValueKind(
        name='instant',
        python_type=datetime,
        valid=(datetime(2030, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc),),
        unencodable=(InvalidSample('naive-datetime', datetime(2030, 1, 1)),),
        misfits=(InvalidSample('not-a-date', 'not-a-date'), InvalidSample('date-only', '2030-01-02')),
    ),
    ValueKind(
        name='plain-date',
        python_type=date,
        valid=(date(2026, 8, 12),),
        unencodable=(),
        misfits=(InvalidSample('day-that-does-not-exist', '2026-02-30'), InvalidSample('int', 5)),
    ),
    ValueKind(
        name='plain-time',
        python_type=time,
        valid=(time(9, 10, 12, 654321),),
        unencodable=(),
        misfits=(InvalidSample('hour-24', '24:00:00'), InvalidSample('int', 5)),
    ),
    ValueKind(
        name='decimal',
        python_type=decimal.Decimal,
        valid=(decimal.Decimal('1.10'), decimal.Decimal('-0.5')),
        unencodable=(
            InvalidSample('nan', decimal.Decimal('NaN')),
            InvalidSample('infinity', decimal.Decimal('Infinity')),
        ),
        misfits=(InvalidSample('not-a-decimal', 'not-a-decimal'), InvalidSample('float', 1.5)),
    ),
    ValueKind(
        name='uuid',
        python_type=uuid.UUID,
        valid=(uuid.UUID(int=0),),
        unencodable=(),
        misfits=(InvalidSample('not-a-uuid', 'not-a-uuid'), InvalidSample('int', 5)),
    ),
    ValueKind(
        name='duration',
        python_type=timedelta,
        valid=(timedelta(0), timedelta(seconds=1, microseconds=1)),
        unencodable=(),
        misfits=(InvalidSample('text', '1s'), InvalidSample('float', 1.5)),
    ),
    ValueKind(
        name='enum',
        python_type=Color,
        valid=(Color.RED,),
        unencodable=(InvalidSample('plain-object', object()),),
        misfits=(InvalidSample('unknown-text', 'blue'), InvalidSample('int', 5)),
    ),
    ValueKind(
        name='array',
        python_type=list[int],
        valid=([], [1, 2, 3]),
        unencodable=(InvalidSample('list-that-holds-itself', _cycle()),),
        misfits=(InvalidSample('text', 'x'), InvalidSample('bad-item', [1, 'x'])),
    ),
    ValueKind(
        name='map',
        python_type=dict[str, int],
        valid=({}, {'a': 1}),
        unencodable=(InvalidSample('int-key', {1: 2}),),
        misfits=(InvalidSample('list', [1, 2]), InvalidSample('bad-value', {'a': 'x'})),
    ),
    ValueKind(
        name='record',
        python_type=Record,
        valid=(Record(x=1, name='a'),),
        unencodable=(InvalidSample('plain-object', object()), InvalidSample('extra-attribute', _extra_record())),
        misfits=(
            InvalidSample('missing-field', {'x': 1}),
            InvalidSample('extra-field', {'x': 1, 'name': 'a', 'extra': 2}),
            InvalidSample('scalar', 5),
        ),
    ),
    ValueKind(
        name='optional',
        python_type=int | None,
        valid=(None, 7),
        unencodable=(InvalidSample('nan', float('nan')),),
        misfits=(InvalidSample('float', 1.5), InvalidSample('text', '7')),
    ),
)

KINDS_BY_NAME: Final[dict[str, ValueKind]] = {kind.name: kind for kind in KINDS}

# The codes that the matrix uses. The test compares each against the model catalog.
INPUT_REFUSED: Final = 'INPUT_REFUSED'
VALUE_OVER_REGISTERED_LIMIT: Final = 'VALUE_OVER_REGISTERED_LIMIT'
SCHEDULE_INPUT_DOES_NOT_FIT: Final = 'SCHEDULE_INPUT_DOES_NOT_FIT'
SCHEDULE_INPUT_TOO_LARGE: Final = 'SCHEDULE_INPUT_TOO_LARGE'
GRAPH_CHECK_INPUT_DOES_NOT_ENCODE: Final = 'GRAPH_CHECK_INPUT_DOES_NOT_ENCODE'
GRAPH_BUILDER_RAISED_ON_CHECK_INPUT: Final = 'GRAPH_BUILDER_RAISED_ON_CHECK_INPUT'
NODE_INPUT_TYPE_MISMATCH: Final = 'NODE_INPUT_TYPE_MISMATCH'
NODE_INPUT_TOO_LARGE: Final = 'NODE_INPUT_TOO_LARGE'
TYPE_CANNOT_CROSS_WIRE: Final = 'TYPE_CANNOT_CROSS_WIRE'
RETURN_TYPE_MISMATCH: Final = 'RETURN_TYPE_MISMATCH'
STORED_INPUT_UNREADABLE: Final = 'STORED_INPUT_UNREADABLE'
RUN_VALUE_UNREADABLE: Final = 'RUN_VALUE_UNREADABLE'
VALUE_CODEC_REFUSED: Final = 'VALUE_CODEC_REFUSED'
STORED_OUTCOME_TYPE_CHANGED: Final = 'STORED_OUTCOME_TYPE_CHANGED'
SCHEDULE_STORED_INPUT_DOES_NOT_FIT: Final = 'SCHEDULE_STORED_INPUT_DOES_NOT_FIT'

MATRIX_CODES: Final[tuple[str, ...]] = (
    INPUT_REFUSED,
    VALUE_OVER_REGISTERED_LIMIT,
    SCHEDULE_INPUT_DOES_NOT_FIT,
    SCHEDULE_INPUT_TOO_LARGE,
    GRAPH_CHECK_INPUT_DOES_NOT_ENCODE,
    GRAPH_BUILDER_RAISED_ON_CHECK_INPUT,
    NODE_INPUT_TYPE_MISMATCH,
    NODE_INPUT_TOO_LARGE,
    TYPE_CANNOT_CROSS_WIRE,
    RETURN_TYPE_MISMATCH,
    STORED_INPUT_UNREADABLE,
    RUN_VALUE_UNREADABLE,
    VALUE_CODEC_REFUSED,
    STORED_OUTCOME_TYPE_CHANGED,
    SCHEDULE_STORED_INPUT_DOES_NOT_FIT,
)

REPOSITORY: Final = Path(__file__).resolve().parents[5]
CATALOG: Final = REPOSITORY / 'spec/model/catalog.toml'


# SAFETY: `value` is any value of a decoded TOML document; only a table is read further.
def _table(value: object) -> dict[str, object] | None:
    """The table `value`, or `None` when it is another value."""
    # SAFETY: the check proved a dict, and a TOML table has text keys.
    return cast('dict[str, object]', value) if isinstance(value, dict) else None


def catalog_codes() -> frozenset[str]:
    """The code names in the model catalog under `spec/model/catalog.toml`."""
    # SAFETY: tomllib.loads decodes a TOML table into a dict; the function checks the catalog table and its member lists below.
    data: dict[str, Any] = tomllib.loads(CATALOG.read_text())
    catalog = _table(data.get('catalog'))
    if catalog is None:
        raise AssertionError('the model catalog has no catalog table')
    codes: set[str] = set()
    for value in catalog.values():
        entry = _table(value)
        members: object = None if entry is None else entry.get('members')
        if isinstance(members, list):
            # SAFETY: the check above proved a list; the text of each member is checked below.
            codes.update(member for member in cast('list[object]', members) if isinstance(member, str))
    return frozenset(codes)


# SAFETY: value is a JSON-native value of the generated matrix; json.dumps reads its shape and this function encodes it as the codec does.
def stored_bytes(value: object) -> bytes:
    """The stored form of a JSON-native value: the plain codec header and canonical UTF-8 JSON."""
    import json

    return b'\x00' + json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode('utf-8')


OF_THE_TYPE_WITH_NO_STORED_FORM: Final = frozenset(
    {'integer-of-4301-digits', 'nan', 'infinity', 'lone-surrogate', 'naive-datetime', 'list-that-holds-itself'}
)
"""The labels of the unencodable samples that have the declared type and break a rule of a stored value. The other ones are of
another type than the wire takes."""
