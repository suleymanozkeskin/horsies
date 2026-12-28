"""How a stored JSON value reads back as the declared type: records, enums, unions, sets, and types that hold themselves."""

from __future__ import annotations

import dataclasses
import enum
import inspect
import json
import sys
import types
from collections.abc import Callable, Iterator, Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, ClassVar, Final, Generic, Literal, NotRequired, Protocol, ReadOnly, Required, TypedDict, TypeVar, cast

import pydantic
import pytest

import perennial
from perennial.core.client_checks.record_unions import read_record_unions
from perennial.core.client_checks.union_forms import shared_json_forms
from perennial.core.codec import MAX_ENCODE_DEPTH, check_wire_type, decode_bytes, decode_parsed, encode_value
from perennial.core.codec_failures import MemberMissing, MemberNotInType, NoUnionBranch, ValueRefused, WrongJsonKind


# SAFETY: `value` is a value of any type of the wire and `declared` a Python type expression, which the standard library has no type for.
def _read_back(value: object, declared: object) -> object:
    """The value that `declared` reads from the stored form of `value`."""
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok), encoded
    read = decode_bytes(encoded.value, declared)
    assert isinstance(read, perennial.Ok), read
    return read.value


# --- a record whose module defines a name of a field type later


@pytest.fixture
def module() -> Iterator[types.ModuleType]:
    made = types.ModuleType('read_of_a_declared_type_module')
    sys.modules[made.__name__] = made
    yield made
    del sys.modules[made.__name__]


class _Names(Protocol):
    """The names that the sources of these tests define: classes and type aliases, which are values of any type here."""

    Order: Callable[..., object]
    Line: Callable[[int], object]
    Itself: object  # SAFETY: a type alias, which the standard library has no type for
    Growing: Mapping[type, object]  # SAFETY: a generic class or alias gives a type expression for a type argument


def _run_in(module: types.ModuleType, source: str) -> _Names:
    """The names of the module after one more part of its source ran, as an import does."""
    exec(compile('from __future__ import annotations\n' + source, module.__name__, 'exec'), module.__dict__)  # noqa: S102 -- the source is a literal of the test
    # SAFETY: each test reads only the names that its own source defines.
    return cast('_Names', module)


_ORDER_OF: Final[dict[str, str]] = {
    'pydantic': 'import pydantic\nclass Order(pydantic.BaseModel):\n    lines: list[Line]\n',
    'dataclass': 'import dataclasses\n@dataclasses.dataclass\nclass Order:\n    lines: list[Line]\n',
    'TypedDict': 'import typing\nclass Order(typing.TypedDict):\n    lines: list[Line]\n',
}
_LINE: Final[str] = 'import dataclasses\n@dataclasses.dataclass\nclass Line:\n    n: int\n'


@pytest.mark.parametrize('kind', list(_ORDER_OF))
def test_a_record_that_names_a_class_defined_later_reads_in_a_process_that_never_made_one(
    module: types.ModuleType, kind: str
) -> None:
    names = _run_in(module, _ORDER_OF[kind] + _LINE)
    read = decode_bytes(b'{"lines":[{"n":1}]}', names.Order)
    # The model or the class is made only now: pydantic learns the later class when it makes the first one.
    order = {'lines': [names.Line(1)]} if kind == 'TypedDict' else names.Order(lines=[names.Line(1)])
    assert read == perennial.Ok(order)
    assert check_wire_type(names.Order, subject='input') == []


@pytest.mark.parametrize('kind', list(_ORDER_OF))
def test_a_record_read_while_its_module_is_imported_reads_again_when_the_missing_class_is_there(
    module: types.ModuleType, kind: str
) -> None:
    names = _run_in(module, _ORDER_OF[kind])
    with pytest.raises(perennial.PerennialDefect, match='Line'):
        _ = decode_bytes(b'{"lines":[{"n":1}]}', names.Order)
    _ = _run_in(module, _LINE)
    assert isinstance(decode_bytes(b'{"lines":[{"n":1}]}', names.Order), perennial.Ok)


def test_two_classes_that_one_function_makes_each_read_their_own_fields() -> None:
    def make(field_type: type[object], default: object) -> type[object]:  # SAFETY: a field type and a value of it, which differ from call to call
        return dataclasses.make_dataclass('Made', [('x', field_type, dataclasses.field(default=default))])

    counts, texts = make(int, 1), make(str, 'a')
    assert _read_back(counts(), counts) == counts()
    assert _read_back(texts(), texts) == texts()
    assert decode_bytes(b'{"x":"a"}', counts) == perennial.Err(WrongJsonKind('int', 'str', path='x'))


# --- the members of a record


class _Order(TypedDict):
    id: int
    note: NotRequired[str]


class _PartOfAnOrder(TypedDict, total=False):
    id: Required[int]
    note: str


class _FixedOrder(_Order):
    code: ReadOnly[NotRequired[Annotated[str, 'the code of the shop']]]


@pytest.mark.parametrize('declared', [_Order, _PartOfAnOrder, _FixedOrder])
def test_a_typed_dict_needs_its_required_members_only(declared: type[object]) -> None:
    # The annotations of this module are texts when Python makes the classes, so `__required_keys__` has both members.
    assert decode_bytes(b'{"id":1}', declared) == perennial.Ok({'id': 1})
    assert decode_bytes(b'{"note":"a"}', declared) == perennial.Err(MemberMissing(declared.__name__, 'id'))
    assert check_wire_type(declared, subject='input') == []


class _Pages[Item](TypedDict):
    items: list[Item]
    next: NotRequired[_Pages[Item]]


def test_a_generic_typed_dict_reads_its_members_as_its_type_argument() -> None:
    pages: _Pages[timedelta] = {'items': [timedelta(seconds=1)], 'next': {'items': []}}
    assert _read_back(pages, _Pages[timedelta]) == pages


@dataclasses.dataclass(frozen=True)
class _WithKeywords:
    a: int
    _: dataclasses.KW_ONLY
    b: int = 2


class _WithPrivatePart(pydantic.BaseModel):
    kind: ClassVar[Callable[[], None] | None] = None
    n: int
    _cache: Callable[[], None] | None = pydantic.PrivateAttr(default=None)


@pytest.mark.parametrize('value', [_WithKeywords(1, b=3), _WithPrivatePart(n=1)], ids=['KW_ONLY', 'a private attribute'])
def test_a_member_that_is_no_field_does_not_refuse_the_record(value: _WithKeywords | _WithPrivatePart) -> None:
    assert check_wire_type(type(value), subject='input') == []
    assert _read_back(value, type(value)) == value


class _Envelope[Item](pydantic.BaseModel):
    item: Item


def test_the_checks_see_the_type_argument_of_a_generic_model() -> None:
    assert check_wire_type(_Envelope[Callable[[], None]], subject='input') != []
    (found,) = shared_json_forms(_Envelope[int | timedelta], subject='input')
    assert found.place == 'input.item'


@dataclasses.dataclass(frozen=True)
class _Items[Item]:
    items: tuple[Item, ...]


@dataclasses.dataclass(frozen=True)
class _Durations(_Items[timedelta]):
    name: str = 'durations'


@dataclasses.dataclass(frozen=True)
class _ItemsAndFirst[Kind](_Items[Kind]):
    first: Kind | None = None


_Kind = TypeVar('_Kind')


@dataclasses.dataclass(frozen=True)
class _One(Generic[_Kind]):
    one: _Kind


@dataclasses.dataclass(frozen=True)
class _DayAndOther(_One[date], Generic[_Kind]):
    """The class and its base name their type parameters with one `TypeVar`."""

    other: _Kind


class _OneMember(TypedDict, Generic[_Kind]):
    one: _Kind


@pytest.mark.parametrize(
    ('value', 'declared'),
    [
        pytest.param(_Durations((timedelta(seconds=1),)), _Durations, id='the subclass gives the type argument'),
        pytest.param(_ItemsAndFirst((date(2026, 1, 1),), date(2026, 1, 2)), _ItemsAndFirst[date], id='the subclass passes its own on'),
        pytest.param(_DayAndOther(date(2026, 1, 1), timedelta(1)), _DayAndOther[timedelta], id='one TypeVar in both classes'),
        pytest.param({'one': timedelta(1)}, _OneMember[timedelta], id='a TypedDict'),
    ],
)
def test_a_field_of_a_generic_base_class_reads_as_the_type_that_the_subclass_gives_it(value: object, declared: object) -> None:  # SAFETY: each case gives a value and its Python type expression, which the standard library has no type for
    assert _read_back(value, declared) == value


@dataclasses.dataclass(frozen=True)
class _Calls(_Items[Callable[[], None]]):
    pass


@dataclasses.dataclass(frozen=True)
class _Waits(_Items[int | timedelta]):
    pass


def test_the_checks_see_the_type_that_a_subclass_gives_to_its_generic_base_class() -> None:
    assert [place for place, _ in check_wire_type(_Calls, subject='input')] == ['input.items']
    assert [found.place for found in shared_json_forms(_Waits, subject='input')] == ['input.items']


# --- enums


class _Level(enum.IntEnum):
    LOW = 1


class _Price(enum.Enum):
    LOW = Decimal('1.50')


class _Opening(enum.Enum):
    FIRST = date(2026, 1, 1)


class _Corner(enum.Enum):
    TOP = (1, 2)


class _Mode(enum.Flag):
    READ = 1
    WRITE = 2


class _Color(enum.Enum):
    RED = 'red'

    @classmethod
    def _missing_(cls, value: object) -> _Color | None:  # SAFETY: the signature of `enum`, which gives the looked up value of any type
        return cls.RED if value == 'RED' else None


@pytest.mark.parametrize('value', [_Level.LOW, _Price.LOW, _Opening.FIRST, _Corner.TOP, _Mode.READ | _Mode.WRITE], ids=str)
def test_an_enum_member_reads_back_from_the_json_form_of_its_value(value: enum.Enum) -> None:
    assert _read_back(value, type(value)) is value


def test_an_enum_reads_a_value_of_an_older_program_through_its_own_missing_rule() -> None:
    assert decode_parsed('RED', _Color) == perennial.Ok(_Color.RED)
    assert decode_parsed('blue', _Color) == perennial.Err(ValueRefused('_Color', 'not a value of _Color'))


@pytest.mark.parametrize('stored', [True, 1.0, '1', None])
def test_an_enum_of_integers_reads_no_other_kind_of_json_value(stored: bool | float | str | None) -> None:
    assert isinstance(decode_parsed(stored, _Level), perennial.Err)


# --- unions


@dataclasses.dataclass
class _Add:
    left: _Term
    right: _Term
    op: Literal['add']


@dataclasses.dataclass
class _Multiply:
    left: _Term
    right: _Term
    op: Literal['multiply']


class _Pair(pydantic.BaseModel):
    left: _Term
    right: _Term
    note: str


class _Halves(TypedDict):
    left: _Term
    right: _Term


type _Term = int | _Add | _Multiply | _Pair | _Halves

_LEAVES_MADE: Final[list[str]] = []


@dataclasses.dataclass
class _Leaf:
    name: str

    def __post_init__(self) -> None:
        _LEAVES_MADE.append(self.name)


class _Wide(pydantic.BaseModel):
    child: _Nested
    more: int


class _Narrow(pydantic.BaseModel):
    child: _Nested


@dataclasses.dataclass
class _Left:
    child: _Nested
    side: Literal['left']


@dataclasses.dataclass
class _Right:
    child: _Nested
    side: Literal['right']


type _Nested = _Leaf | _Wide | _Narrow | _Left | _Right


# SAFETY: a JSON object that holds one object less in each step
def _leaf_inside(levels: int, level: Mapping[str, str]) -> dict[str, object]:
    """The object of a leaf inside `levels` objects, each with the members of `level`."""
    return {'name': 'a'} if levels == 0 else {'child': _leaf_inside(levels - 1, level), **level}


@pytest.mark.parametrize(
    'level',
    [pytest.param({}, id='a required member'), pytest.param({'side': 'right'}, id='a literal')],
)
def test_a_value_nested_in_a_union_of_records_is_read_once(level: dict[str, str]) -> None:
    # Each level fits the second record of its kind. The first one differs only in a member that is declared after the nested value.
    _LEAVES_MADE.clear()
    read = decode_parsed(_leaf_inside(20, level), _Nested)
    assert isinstance(read, perennial.Ok), read
    assert _LEAVES_MADE == ['a']


def test_each_record_of_a_nested_union_reads_back_as_itself() -> None:
    term = _Add(_Multiply(1, 2, 'multiply'), _Pair(left=3, right={'left': 4, 'right': 5}, note='a'), 'add')
    assert _read_back(term, _Term) == term


def test_the_refusal_of_an_object_names_the_record_that_it_fits_and_no_other_record() -> None:
    refused = decode_parsed({'left': 1, 'right': 'two', 'op': 'add'}, _Term)
    assert isinstance(refused, perennial.Err) and isinstance(refused.error, NoUnionBranch), refused
    assert [reason.partition(':')[0] for reason in refused.error.tried] == ["<class 'int'>", repr(_Add)]


def test_an_optional_value_gives_the_failure_of_its_type() -> None:
    assert decode_parsed('a', int | None) == perennial.Err(WrongJsonKind('int', 'str'))
    assert decode_parsed([{'id': 1, 'extra': 2}], list[_Order] | None) == perennial.Err(MemberNotInType('[0][entry 1]'))


# --- the place of a failure


@dataclasses.dataclass(frozen=True)
class _Line:
    price: Decimal


class _Lines(TypedDict):
    lines: list[_Line]


class _Shop(pydantic.BaseModel):
    order: _Lines
    price_by_name: dict[str, _Line] = {}
    pair: tuple[int, _Line] | None = None
    first: int = pydantic.Field(default=0, validation_alias=pydantic.AliasPath('numbers', 0, 'first'))


_GOOD: Final[Mapping[str, str]] = {'price': '1.50'}


@pytest.mark.parametrize(
    ('stored', 'message'),
    [
        pytest.param({'order': {'lines': [_GOOD, _GOOD, {'price': 1.5}]}}, 'order.lines[2].price: expected Decimal str, got float', id='items'),
        pytest.param({'order': {'lines': [dict[str, str]()]}}, "order.lines[0]: _Line missing required member 'price'", id='a missing member'),
        pytest.param({'order': {'lines': [{**_GOOD, 'x': 1}]}}, 'order.lines[0][entry 1]: the member is not named by its type, so it would be dropped', id='an unknown member'),
        pytest.param({'order': {'lines': 5}}, 'order.lines: expected list, got int', id='a container'),
        pytest.param({'order': {'lines': []}, 'price_by_name': {'tea': {'price': 'x'}}}, "price_by_name[entry 0].price: invalid Decimal: [<class 'decimal.ConversionSyntax'>]", id='a mapping'),
        pytest.param({'order': {'lines': []}, 'pair': [1, {'price': None}]}, 'pair[1].price: expected Decimal str, got NoneType', id='a place of a tuple'),
        pytest.param({'order': {'lines': []}, 'numbers': [{'first': 'x'}]}, 'numbers[0].first: expected int, got str', id='an alias path of a model'),
    ],
)
def test_a_stored_value_that_does_not_fit_names_the_part_that_fails(stored: Mapping[str, object], message: str) -> None:  # SAFETY: each case is a JSON object with values of any kind
    refused = decode_parsed(stored, _Shop)
    assert isinstance(refused, perennial.Err) and refused.error.message == message, refused


def test_a_failure_of_the_whole_value_has_no_place() -> None:
    refused = decode_bytes(b'"text"', int)
    assert isinstance(refused, perennial.Err) and refused.error.message == 'expected int, got str', refused


class _WithARule(pydantic.BaseModel):
    count: int = pydantic.Field(le=10)


def test_the_refusal_of_a_model_names_the_place_of_the_model_and_its_own_field() -> None:
    refused = decode_parsed([{'count': 1}, {'count': 11}], list[_WithARule])
    assert isinstance(refused, perennial.Err), refused
    assert refused.error.message == '[1]: _WithARule validation failed: count: Input should be less than or equal to 10'


@dataclasses.dataclass(frozen=True)
class _Bag:
    order: list[_Line | dict[str, object]]  # SAFETY: the test puts values of any type into the mapping


@pytest.mark.parametrize(
    ('bad', 'problem'),
    [
        pytest.param(float('nan'), 'non-finite float is not allowed', id='a number that is not finite'),
        pytest.param(datetime(2026, 1, 1), 'naive datetime is not allowed on wire; use timezone-aware datetime', id='a datetime with no zone'),
        pytest.param({1: 'a'}, 'JSON object key must be str, got int', id='a key that is no text'),
        pytest.param(object(), 'value of type object cannot cross the wire', id='a type with no wire form'),
        pytest.param('\ud800', 'string contains a lone UTF-16 surrogate', id='a text that UTF-8 cannot write'),
        pytest.param({'\ud800': 1}, 'string contains a lone UTF-16 surrogate', id='a key that UTF-8 cannot write'),
    ],
)
def test_a_value_that_cannot_cross_the_wire_names_the_part_that_fails(bad: object, problem: str) -> None:  # SAFETY: each case is a value that has no wire form
    refused = encode_value(_Bag(order=[_Line(Decimal(1)), {'note': bad}]))
    assert isinstance(refused, perennial.Err) and refused.error.message == f'order[1][entry 0]: {problem}', refused


# --- sets


def test_an_item_that_a_set_cannot_hold_is_a_value_that_does_not_fit() -> None:
    refused = decode_bytes(b'[[1,2]]', set[object])
    assert isinstance(refused, perennial.Err) and isinstance(refused.error, ValueRefused), refused
    assert _read_back({(1, 2)}, set[tuple[int, int]]) == {(1, 2)}


# --- types that hold themselves

type _Json = None | bool | int | str | list[_Json] | dict[str, _Json]
type _Tree[Leaf] = Leaf | list[_Tree[Leaf]]


@dataclasses.dataclass
class _Chain:
    next: _Chain | None


# A type checker refuses some of these types, so the tests give them as text.
_GROWING: Final[Mapping[str, str]] = {
    'a union': 'type Growing[Leaf] = Leaf | Growing[list[Leaf]]\n',
    'the items of a list': 'type Growing[Leaf] = Leaf | list[Growing[list[Leaf]]]\n',
    'twice as large in each step': 'type Growing[Leaf] = Leaf | list[Growing[tuple[Leaf, Leaf]]]\n',
    'a field of a record': (
        'import dataclasses\n@dataclasses.dataclass\nclass Growing[Item]:\n    item: Item\n    next: Growing[list[Item]] | None\n'
    ),
}


@pytest.mark.parametrize(
    ('value', 'declared'),
    [
        pytest.param({'a': [None, 1, {'b': 'c'}]}, _Json, id='json'),
        pytest.param([timedelta(seconds=1), [timedelta(seconds=2)]], _Tree[timedelta], id='a tree of a generic alias'),
        pytest.param(_Chain(_Chain(None)), _Chain, id='a record'),
    ],
)
def test_a_value_of_a_type_that_holds_itself_reads_back(value: object, declared: object) -> None:  # SAFETY: each case gives a value and its Python type expression, which the standard library has no type for
    assert check_wire_type(declared, subject='input') == []
    assert shared_json_forms(declared, subject='input') == []
    assert _read_back(value, declared) == value


@pytest.mark.parametrize('place', list(_GROWING))
def test_a_type_that_grows_in_each_step_is_refused_with_its_name(module: types.ModuleType, place: str) -> None:
    declared = _run_in(module, _GROWING[place]).Growing[int]
    ((subject, detail),) = check_wire_type(types.GenericAlias(dict, (str, declared)), subject='input')
    assert subject == 'input' and 'Growing[int]' in detail and 'has no end' in detail
    assert shared_json_forms(declared, subject='input') == []


@pytest.mark.parametrize('source', ['type Itself = Itself\n', 'type Itself = Other\ntype Other = Itself\n'])
def test_an_alias_that_names_only_itself_has_no_wire_form(module: types.ModuleType, source: str) -> None:
    ((subject, detail),) = check_wire_type(_run_in(module, source).Itself, subject='input')
    assert subject == 'input' and 'cannot cross the wire' in detail


@pytest.mark.parametrize('place', list(_GROWING))
def test_the_record_unions_of_a_program_with_a_type_that_grows_can_be_read(module: types.ModuleType, place: str) -> None:
    declared = _run_in(module, _GROWING[place]).Growing[int]

    async def body(attempt: perennial.AsyncAttempt, value: object) -> perennial.TaskResult[int]:  # SAFETY: the test writes the type of the case into the annotations
        _ = (attempt, value)
        return perennial.Ok(1)

    body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': declared, 'return': perennial.TaskResult[int]}
    task = perennial.task('grows', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=1))(body)
    assert read_record_unions(perennial.Definitions(tasks=(task,))) == []


def _nested(levels: int) -> list[object]:  # SAFETY: a list that holds a list, and so on
    value: list[object] = []
    for _ in range(levels - 1):
        value = [value]
    return value


def test_a_value_as_deep_as_the_encoder_allows_reads_back() -> None:
    chain = _Chain(None)
    for _ in range(MAX_ENCODE_DEPTH - 1):
        chain = _Chain(chain)
    assert json.dumps(_read_back(_nested(MAX_ENCODE_DEPTH), _Json)) == json.dumps(_nested(MAX_ENCODE_DEPTH))
    read, levels = cast('_Chain | None', _read_back(chain, _Chain)), 0  # SAFETY: the read value has the declared type
    while read is not None:
        read, levels = read.next, levels + 1
    assert levels == MAX_ENCODE_DEPTH


def test_a_value_that_nests_deeper_than_the_free_stack_is_a_value_that_does_not_fit() -> None:
    stored = json.dumps(_nested(MAX_ENCODE_DEPTH)).encode()

    def with_a_full_stack(frames: int) -> perennial.Ok[object] | perennial.Err[object]:  # SAFETY: the two results of the decoder
        return decode_bytes(stored, _Json) if frames == 0 else with_a_full_stack(frames - 1)

    free = sys.getrecursionlimit() - len(inspect.stack(context=0))
    # The native decoder uses an explicit heap stack instead of Python recursion per JSON level,
    # so MAX_ENCODE_DEPTH still decodes cleanly when only MAX_ENCODE_DEPTH Python frames remain.
    assert isinstance(with_a_full_stack(free - MAX_ENCODE_DEPTH), perennial.Ok)
    # When the Python call stack itself is exhausted on entry, decode_bytes refuses cleanly instead of raising RecursionError.
    refused = with_a_full_stack(free - 3)
    assert isinstance(refused, perennial.Err) and isinstance(refused.error, ValueRefused), refused
